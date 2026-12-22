"""Measure a trusted installed wheel in fresh interpreters, with captured data only.

See docs/architecture/import-cost.md for setup and how to interpret the results.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import platform
import statistics
import subprocess
import sys
import time
from importlib import metadata
from io import BytesIO
from pathlib import Path
from typing import TypedDict


_FIXTURES = Path(__file__).resolve().parents[1] / "tests"
_MBB = _FIXTURES / "fixtures/espn/basketball_pbp/release_mbb_2024_401574445.parquet"
_PWHL = _FIXTURES / "contracts/fixtures/raw_captures/pwhl_schedule_master.parquet"
_URL = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
    "espn_mens_college_basketball_pbp/play_by_play_2024.parquet"
)


class Sample(TypedDict):
    import_ms: float
    first_load_ms: float
    box_ms: float
    peak_rss_bytes: int
    imported_modules: int
    parity: dict[str, object]


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _version(target: Path) -> str:
    for dist in metadata.distributions(path=[str(target)]):
        if (
            dist.name == "sportsdataverse"
            and dist.read_text("WHEEL")
            and (target / "sportsdataverse/__init__.py").is_file()
        ):
            return dist.version
    raise ValueError(f"{target} must contain an installed sportsdataverse wheel")


def _capture(url: str) -> BytesIO:
    if url != _URL:
        raise ValueError(f"Unexpected release URL {url!r}")
    return BytesIO(_MBB.read_bytes())


def _peak_bytes() -> int:
    """High-water mark of this child only, including the captured box computation."""
    if sys.platform == "win32":
        import psutil

        return psutil.Process().memory_info().peak_wset
    import resource

    size = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(size if sys.platform == "darwin" else size * 1024)


def _probe(target: Path) -> Sample:
    """Run once in an isolated child. Keep validation and discovery outside both timers."""
    if "sportsdataverse" in sys.modules:
        raise RuntimeError("Package already imported before the benchmark")
    sys.path.insert(0, str(target))
    root_logger = logging.getLogger()
    original = (tuple(root_logger.handlers), root_logger.level)

    start = time.perf_counter()
    import sportsdataverse as sdv

    imported = time.perf_counter()
    if Path(sdv.__file__).resolve() != target / "sportsdataverse/__init__.py":
        raise RuntimeError(f"Imported the wrong package: {sdv.__file__}")
    module_count = sum(k.startswith("sportsdataverse.") for k in sys.modules)
    eager = {k: v for k, v in vars(sdv).items() if not k.startswith("_")}
    for module in ("find", "discover", "cache"):
        if eager[module] is not sys.modules[f"sportsdataverse.{module}"]:
            raise RuntimeError(f"Wrong root binding for {module}")
    # Generated loader names are assembled dynamically by the league's __all__.
    loader = eager["load_mbb_pbp"]
    if loader is not vars(sdv.mbb)["load_mbb_pbp"] or eager["list_functions"] is not sdv.discover.list_functions:
        raise RuntimeError("Eager imports no longer match their defining modules")

    from sportsdataverse import _codegen_runtime

    _codegen_runtime._release_bytes = _capture
    before_load = time.perf_counter()
    plays = loader([2024])
    loaded = time.perf_counter()

    with gzip.open(_MBB.with_name("mbb_401830342.json.gz"), "rt", encoding="utf8") as stream:
        body = json.load(stream)
    before_box = time.perf_counter()
    box = sdv.mbb.helper_mbb_team_box(body)
    box_ms = (time.perf_counter() - before_box) * 1000
    peak = _peak_bytes()
    if box.height != 2 or set(box["game_id"].to_list()) != {401830342}:
        raise RuntimeError("Captured team box changed")

    import polars as pl

    captured = pl.read_parquet(_MBB)
    if (
        plays.height != 284
        or plays.select(captured.columns).schema != captured.schema
        or not plays.select(captured.columns).equals(captured)
        or plays["game_id"].unique().to_list() != [401574445]
        or not plays["play_id"].equals(plays["id"])
    ):
        raise RuntimeError("Captured MBB game changed")
    urls = pl.read_parquet(_PWHL, columns=["game_json_url"])["game_json_url"]
    if urls.dtype != pl.String or urls.str.len_chars().sum() != 34408 or urls.null_count() != 155:
        raise RuntimeError("Polars did not read the captured arrow.r.vctrs values as strings")
    functions = sdv.list_functions()
    if "load_mbb_pbp" not in functions["mbb"]:
        raise RuntimeError("Public loader missing from discovery")
    handlers = logging.getLogger("sportsdataverse").handlers
    if (tuple(root_logger.handlers), root_logger.level) != original or not any(
        isinstance(h, logging.NullHandler) for h in handlers
    ):
        raise RuntimeError("The package changed application logging or lost its NullHandler")

    # Record names and owners from the eager namespace, before discovery can populate more modules.
    exports = [
        (n, getattr(v, "__module__", ""), getattr(v, "__qualname__", getattr(v, "__name__", "")))
        for n, v in eager.items()
    ]
    return {
        "imported_modules": module_count,
        "box_ms": box_ms,
        "peak_rss_bytes": peak,
        "import_ms": (imported - start) * 1000,
        "first_load_ms": (loaded - before_load) * 1000,
        "parity": {
            "eager_names": len(exports),
            "eager_sha256": _digest(exports),
            "discovery_sha256": _digest(functions),
            "package_handlers": [type(h).__name__ for h in handlers],
            "polars_config": pl.Config.state(if_set=True),
            "pwhl_urls_sha256": _digest(urls.to_list()),
            "mbb_rows": plays.height,
            "team_box": _digest([str(box.schema), box.write_json()]),
            "mbb_sha256": _digest([str(plays.schema), plays.select("game_id", "play_id", "athlete_id_1").rows()]),
        },
    }


def _sample(target: Path) -> Sample:
    output = subprocess.check_output([sys.executable, "-I", str(Path(__file__).resolve()), "--probe", str(target)])
    return json.loads(output)


def _report(samples: list[Sample], version: str) -> dict[str, object]:
    parity = samples[0]["parity"]
    if any(s["parity"] != parity for s in samples):
        raise RuntimeError("Parity differs between fresh processes")
    imports = [round(s["import_ms"], 3) for s in samples]
    loads = [round(s["first_load_ms"], 3) for s in samples]
    metrics: dict[str, list[float] | list[int]] = {
        "import_ms": imports,
        "first_load_ms": loads,
        "box_ms": [round(s["box_ms"], 3) for s in samples],
        "peak_rss_bytes": [s["peak_rss_bytes"] for s in samples],
    }
    return {
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "sportsdataverse": version,
            "polars": metadata.version("polars"),
            "pyarrow": metadata.version("pyarrow"),
        },
        "imported_modules": [s["imported_modules"] for s in samples],
        **metrics,
        **{f"median_{k}": statistics.median(v) for k, v in metrics.items()},
        "ranges": {k: [min(v), max(v)] for k, v in metrics.items()},
        "parity": parity,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path, help="Trusted wheel installation directory")
    parser.add_argument("--runs", type=int, default=5, help="Number of fresh interpreters")
    parser.add_argument("--baseline", type=Path, help="Compare parity with an earlier JSON report")
    parser.add_argument("--report", type=Path, help="Also write the JSON report to this file")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    if args.report and args.baseline and args.report.resolve() == args.baseline.resolve():
        parser.error("--report must not overwrite --baseline")
    target = args.target.resolve()
    try:
        version = _version(target)
    except ValueError as exc:
        parser.error(str(exc))

    baseline = json.loads(args.baseline.read_text(encoding="utf-8"))["parity"] if args.baseline else None
    result = _report([_sample(target) for _ in range(args.runs)], version)
    text = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.report:
        args.report.write_text(text, encoding="utf-8")
    print(text, end="")
    if baseline is not None and baseline != result["parity"]:
        print("Parity changed. Compare the two reports and run tools/compare_exports.py.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    if sys.argv[1:2] == ["--probe"]:
        print(json.dumps(_probe(Path(sys.argv[2]))))
    else:
        raise SystemExit(main())
