"""Benchmark both RDS writers in fresh processes on real captures.

From the repository root run python tools/validation/rds_benchmark.py.
Requires Rscript on PATH, psutil on Windows and local Git history through #2159.
Peak RSS includes the interpreter, Polars and the loaded source. No performance
threshold applies. Always check byte parity and native R readback first.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

SOURCES = {
    "wide": "wyscout/2058017_spadl.parquet",
    "long": "bb_possession_flags/nba_pbp_2024.parquet",
    "dates": "bb_coach_seasons/mbb_schedule_2025.parquet",
    "release": "pwhl_player_impact/play_by_play_2025_slice.parquet",
}
BEFORE = "2649d93fbb8^:sportsdataverse/_rds.py"


def peak_bytes() -> int:
    """Use the wheel benchmark's byte conversion on every platform."""
    from tools.benchmark_import import _peak_bytes

    return _peak_bytes()


def measure(module: Path, source: Path, output: Path) -> None:
    import polars as pl

    spec = importlib.util.spec_from_file_location("rds_benchmark_writer", module)
    if spec is None or spec.loader is None:
        raise ImportError(module)
    writer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(writer)
    frame = pl.read_parquet(source)
    started = time.perf_counter()
    with patch("gzip.time.time", return_value=1700000000):
        writer.write_rds(frame, output)
    result = dict(
        seconds=round(time.perf_counter() - started, 4),
        peak_bytes=peak_bytes(),
        shape=frame.shape,
        nulls=sum(frame.null_count().row(0)),
        dates=frame.dtypes.count(pl.Date),
    )
    print(json.dumps(result))


def benchmark(root: Path, temp: Path, name: str) -> dict:
    source = root / "tests/fixtures" / SOURCES[name]
    info: dict = {"source": str(source.relative_to(root)), "sha256": hashlib.sha256(source.read_bytes()).hexdigest()}
    outputs = []
    for variant in ("before", "after"):
        destination = temp / variant / (name + ".rds")
        destination.parent.mkdir(exist_ok=True)
        module = temp / "before.py" if variant == "before" else root / "sportsdataverse/_rds.py"
        command = [sys.executable, __file__, "--measure", str(module), str(source), str(destination)]
        info[variant] = json.loads(subprocess.check_output(command))
        outputs.append(destination)
    digests = {hashlib.sha256(path.read_bytes()).hexdigest() for path in outputs}
    if len(digests) != 1:
        raise ValueError(f"RDS bytes differ for {name}")
    rows, cols = info["after"]["shape"]
    check = """
    paths <- commandArgs(TRUE)
    a <- readRDS(paths[1])
    b <- readRDS(paths[2])
    stopifnot(is.data.frame(a), identical(a,b), nrow(a)==as.integer(paths[3]), ncol(a)==as.integer(paths[4]))
    texts <- Filter(is.character,b)
    stopifnot(all(vapply(texts, function(x) all(validUTF8(enc2utf8(x[!is.na(x)]))), logical(1))))
    cat(sum(is.na(b)), sum(vapply(b, inherits, logical(1), "Date")))
    """
    script = temp / "readback.R"
    script.write_text(check, encoding="utf8")
    values = subprocess.check_output(["Rscript", "--vanilla", script, *outputs, str(rows), str(cols)])
    missing, dates = map(int, values.split())
    if missing != info["after"]["nulls"] or dates != info["after"]["dates"]:
        raise ValueError(f"R missing values or column classes differ for {name}")
    return dict(info, rds_bytes=outputs[0].stat().st_size, rds_sha256=digests.pop(), nulls=missing, date_columns=dates)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--measure", nargs=3, type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.measure:
        measure(*args.measure)
        return
    root = Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory() as directory:
        temp = Path(directory)
        (temp / "before.py").write_bytes(subprocess.check_output(["git", "show", BEFORE], cwd=root))
        print(json.dumps({name: benchmark(root, temp, name) for name in SOURCES}, indent=2))


if __name__ == "__main__":
    if not __package__:
        # Direct script execution, including the fresh --measure process.
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    main()
