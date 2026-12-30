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
import re
import statistics
import subprocess
import sys
import time
from importlib import metadata
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict, cast

if TYPE_CHECKING:
    import polars as pl


_FIXTURES = Path(__file__).resolve().parents[1] / "tests"
_MBB = _FIXTURES / "fixtures/espn/basketball_pbp/release_mbb_2024_401574445.parquet"
_MBB_ROWS = 284
_PWHL = _FIXTURES / "contracts/fixtures/raw_captures/pwhl_schedule_master.parquet"
_URL = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
    "espn_mens_college_basketball_pbp/play_by_play_2024.parquet"
)


class _Parity(TypedDict):
    eager_names: int
    eager_sha256: str
    discovery_sha256: str
    package_handlers: list[str]
    polars_config: dict
    pwhl_urls_sha256: str
    mbb_rows: int
    team_box: str
    mbb_sha256: str


class Sample(TypedDict):
    import_ms: float
    first_load_ms: float
    box_ms: float
    peak_rss_bytes: int
    imported_modules: int
    parity: _Parity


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
    """Process high-water mark in bytes. Both benchmarks call this inside the measured child."""
    if sys.platform == "win32":
        import psutil

        return int(psutil.Process().memory_info().peak_wset)
    import resource

    size = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(size if sys.platform == "darwin" else size * 1024)


def _verify_captures(plays: pl.DataFrame) -> pl.Series:
    import polars as pl

    captured = pl.read_parquet(_MBB)
    if (
        plays.height != _MBB_ROWS
        or plays.select(captured.columns).schema != captured.schema
        or not plays.select(captured.columns).equals(captured)
        or plays["game_id"].unique().to_list() != [401574445]
        or not plays["play_id"].equals(plays["id"])
    ):
        raise RuntimeError("Captured MBB game changed")
    urls = pl.read_parquet(_PWHL, columns=["game_json_url"])["game_json_url"]
    if urls.dtype != pl.String or urls.str.len_chars().sum() != 34408 or urls.null_count() != 155:
        raise RuntimeError("Polars did not read the captured arrow.r.vctrs values as strings")
    return urls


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

    urls = _verify_captures(plays)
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


def _check_parity(parity: object) -> None:
    """Reject damaged evidence even when the report contains just one run."""
    if not isinstance(parity, dict) or parity.keys() != _Parity.__required_keys__:
        raise ValueError("Incomplete benchmark parity evidence")
    for key in ("eager_sha256", "discovery_sha256", "pwhl_urls_sha256", "team_box", "mbb_sha256"):
        value = parity[key]
        if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
            raise ValueError(f"Invalid benchmark digest: {key}")
    for key in ("eager_names", "mbb_rows"):
        if type(parity[key]) is not int or parity[key] <= 0:
            raise ValueError(f"Invalid benchmark count: {key}")
    if parity["mbb_rows"] != _MBB_ROWS or not isinstance(parity["polars_config"], dict):
        raise ValueError("Invalid benchmark capture or Polars configuration")
    handlers = parity["package_handlers"]
    if not isinstance(handlers, list) or not handlers or not all(isinstance(name, str) for name in handlers):
        raise ValueError("Invalid benchmark package handlers")


def _decode_sample(output: bytes) -> Sample:
    """Validate the isolated child's measurements before aggregating any runs."""
    try:
        sample: object = json.loads(output)
    except ValueError as exc:
        raise ValueError("Invalid benchmark JSON from child process") from exc
    if not isinstance(sample, dict) or sample.keys() != Sample.__required_keys__:
        raise ValueError("Unexpected benchmark fields from child process")
    for key in ("import_ms", "first_load_ms", "box_ms"):
        value = sample[key]
        if type(value) not in (int, float) or not 0 <= value <= sys.float_info.max:
            raise ValueError(f"Invalid benchmark duration: {key}")
    for key in ("peak_rss_bytes", "imported_modules"):
        if type(sample[key]) is not int or sample[key] <= 0:
            raise ValueError(f"Invalid benchmark count: {key}")
    _check_parity(sample["parity"])
    return cast(Sample, sample)


def _sample(target: Path) -> Sample:
    output = subprocess.check_output([sys.executable, "-I", str(Path(__file__).resolve()), "--probe", str(target)])
    return _decode_sample(output)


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
