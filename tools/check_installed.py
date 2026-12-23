"""Exercise the installed distribution in an isolated process outside the checkout."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from importlib import metadata
from pathlib import Path

RESOURCES = ("py.typed", "cfb/models/cfb_cp_model.ubj", "schemas/raw/espn_summary.yaml")


def check_files(package: Path) -> None:
    for name in RESOURCES:
        path = package / name
        if not path.is_file() or (name != "py.typed" and not path.stat().st_size):
            raise FileNotFoundError(f"Missing wheel resource: {name}")


def verify(site: Path) -> None:
    sys.path.insert(0, str(site))
    import sportsdataverse as sdv
    import sdv_cli

    package = site / "sportsdataverse"
    if (
        Path(sdv.__file__).resolve() != package / "__init__.py"
        or Path(sdv_cli.__file__).resolve().parent != site / "sdv_cli"
    ):
        raise RuntimeError("Imports escaped the wheel installation")
    check_files(package)
    if "load_mbb_pbp" not in sdv.list_functions()["mbb"]:
        raise RuntimeError("Installed loader missing from discovery")
    dist = metadata.distribution("sportsdataverse")
    (entry,) = dist.entry_points.select(group="console_scripts", name="sdv")
    if entry.load()(["--help"]) not in (None, 0):
        raise RuntimeError("Installed sdv CLI did not start")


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", type=Path)
    parser.add_argument("--base", type=Path)
    parser.add_argument("--types", action="store_true", help="Check typed consumers against the installed wheel")
    parser.add_argument("--runs", type=int, default=1)
    args = parser.parse_args()
    if args.verify:
        verify(args.verify.resolve())
        return
    script = Path(__file__).resolve()
    sources = [("base", args.base.resolve())] if args.base else []
    sources.append(("candidate", script.parents[1]))
    with tempfile.TemporaryDirectory() as tmp:
        for label, source in sources:
            site = Path(tmp) / label
            build(source, site)
            subprocess.run([sys.executable, "-I", str(script), "--verify", str(site)], cwd=tmp, check=True)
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
