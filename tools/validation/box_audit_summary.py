"""Annotate the scheduled job, including any levels lost to download or validation failure."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from tools.validation.box_report import SOURCES


def summarize(folder: Path) -> list[str]:
    """Emit workflow warnings from fixed labels and counts only."""
    artifact = "box-audit"
    if "GITHUB_RUN_ID" in os.environ and "GITHUB_RUN_ATTEMPT" in os.environ:
        artifact += f"-{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}"
    delivery = f"Local results in {folder}"
    if os.environ.get("SDV_BOX_DELIVERED") == "true":
        delivery = f"Details in {artifact}"
    elif "SDV_BOX_DELIVERED" in os.environ or os.environ.get("GITHUB_ACTIONS") == "true":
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
                if not (folder / f"{stem}.parquet").is_file():
                    raise FileNotFoundError
                counts = r["counts"]
                if not isinstance(counts, dict) or any(type(n) is not int or n < 0 for n in counts.values()):
                    raise ValueError("invalid counts")
                total = sum(counts.values())
                detail = ", ".join(f"{k} {n:,}" for k, n in counts.items())
                lines.append(f"| {source} | {level} | {r['official']:,} | {r['rebuilt']:,} | {detail or '0'} |")
                if total:
                    print(f"::warning::{stem} has {total} box findings. {delivery}.")
            except (OSError, ValueError, KeyError, TypeError):
                lines.append(f"| {source} | {level} | | | Not validated |")
                print(f"::warning::{stem} was not validated. Check the inputs and validation log.")
    return lines


if __name__ == "__main__":
    table = "\n".join(summarize(Path(sys.argv[1]))) + "\n"
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf8") as f:
            f.write(table)
    else:
        print(table)
