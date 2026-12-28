"""Annotate the scheduled job, including any levels lost to download or validation failure."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import polars as pl

from tools.validation.box_audit import verified_detail
from tools.validation.box_report import SOURCES


def _summary(folder: Path) -> tuple[list[str], bool]:
    """Emit workflow warnings from fixed labels and counts only."""
    artifact = "box-audit"
    if "GITHUB_RUN_ID" in os.environ and "GITHUB_RUN_ATTEMPT" in os.environ:
        artifact += f"-{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}"
    complete = True
    delivery = f"Local results in {folder}"
    if os.environ.get("SDV_BOX_DELIVERED") == "true":
        delivery = f"Details in {artifact}"
    elif "SDV_BOX_DELIVERED" in os.environ or os.environ.get("GITHUB_ACTIONS") == "true":
        complete = False
        delivery = "No detail upload confirmed. Check the upload step and rerun if needed"
        print(f"::warning::{delivery}.")
    lines = [
        "### Box discrepancy audit",
        delivery,
        "",
        "ESPN basketball uses the same sample and cutoff as its parity gates. Counts include missing rows and unreported values.",
        "",
        "| Source | Level | Official rows | Rebuilt rows | Findings |",
        "|---|---|---:|---:|---|",
    ]
    for source in [*SOURCES, "ESPN nba", "ESPN wnba", "ESPN mbb", "ESPN wbb"]:
        for level in ["player"] if source == "ESPN NFL players" else ["team", "player"]:
            stem = f"{source}-{level}"
            try:
                r = json.loads((folder / f"{stem}.json").read_text(encoding="utf8"))
                _, counts = verified_detail(r, (folder / f"{stem}.parquet").read_bytes(), level, stem)
                total = sum(counts.values())
                detail = ", ".join(f"{k} {n:,}" for k, n in counts.items())
                lines.append(f"| {source} | {level} | {r['official']:,} | {r['rebuilt']:,} | {detail or '0'} |")
                if total:
                    print(f"::warning::{stem} has {total} box findings. {delivery}.")
            except (OSError, ValueError, KeyError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException):
                complete = False
                lines.append(f"| {source} | {level} | | | Not validated |")
                print(f"::warning::{stem} was not validated. Check the inputs and validation log.")
    return lines, complete


def summarize(folder: Path) -> list[str]:
    """Return the weekly annotations even when only some sources were delivered."""
    return _summary(folder)[0]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--require-complete",
        action="store_true",
        help="Return 2 for missing or invalid evidence, independently of statistical discrepancies",
    )
    args = parser.parse_args(argv)
    lines, complete = _summary(args.directory)
    table = "\n".join(lines) + "\n"
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf8") as f:
            f.write(table)
    else:
        print(table)

    return 2 if args.require_complete and not complete else 0


if __name__ == "__main__":
    raise SystemExit(main())
