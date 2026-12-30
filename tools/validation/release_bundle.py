"""Audit multiple local release_check directories without fetching or rebuilding.

Run python -m tools.validation.release_bundle --expect mbb-2026 wbb-2026
--reports out/mbb out/wbb. Dataset labels must uniquely identify the season
and level. A clean result requires readback and hashed evidence. This checks
internal consistency, not the authenticity of the supplied manifest.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
from pathlib import Path
from typing import Any

import polars as pl


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate receipt field")
    return result


def _receipt(folder: Path) -> tuple[str, list[str]]:
    data = json.loads((folder / "manifest.json").read_bytes(), object_pairs_hook=_unique)
    if not isinstance(data, dict) or type(data.get("version")) is not int or data["version"] != 1:
        raise ValueError("unsupported receipt")
    label = data["dataset"]
    if not isinstance(label, str) or not label.strip():
        raise ValueError("missing dataset")
    issues = []
    if data["status"] != "clean" or data["controls"] != []:
        issues.append("review")
    inputs = data["inputs"]
    if not isinstance(inputs, dict) or not all(
        isinstance(inputs.get(k), dict) for k in ("candidate", "official", "baseline", "finals")
    ):
        raise ValueError("incomplete input metadata")
    for name, source in inputs.items():
        if (
            not isinstance(source, dict)
            or not isinstance(source.get("sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", source["sha256"])
        ):
            raise ValueError(f"bad input digest for {name}")
        if type(source.get("rows")) is not int or source["rows"] <= 0 or not source.get("schema"):
            raise ValueError(f"bad input metadata for {name}")
    if data["readback_checked"] is not True or "readback" not in inputs or inputs["candidate"] != inputs["readback"]:
        issues.append("unverified readback")
    outputs = data.get("outputs")
    if not isinstance(data.get("findings"), dict):
        raise ValueError("missing finding counts")
    if outputs is None:
        issues.append("legacy receipt without digests")
    else:
        actual = {p.name for p in folder.glob("*.parquet")}
        required = {"candidate.parquet", "baseline.parquet", "finding-changes.parquet"}
        if "readback" in inputs:
            required.add("readback.parquet")
        if not isinstance(outputs, dict) or set(outputs) != actual or not required <= actual:
            raise ValueError("incomplete evidence inventory")
        if actual - required:
            issues.append("additional control evidence")
        for name in sorted(actual):
            path = folder / name
            if path.is_symlink() or not path.is_file():
                raise ValueError("expected a local detail file")
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != outputs[name]:
                raise ValueError(f"changed evidence: {name}")
            if name == "finding-changes.parquet":
                changes = pl.read_parquet(io.BytesIO(raw), columns=["introduced", "retained", "disappeared"])
                totals = {}
                for k in changes.columns:
                    series = changes[k]
                    if not series.dtype.is_integer() or series.null_count() or (series < 0).any():
                        raise ValueError(f"invalid {k} change counts")
                    totals[k] = sum(series.to_list())
                for side, field in [("candidate", "introduced"), ("baseline", "disappeared")]:
                    counts_by_kind = data["findings"].get(side)
                    if not isinstance(counts_by_kind, dict) or totals[field] + totals["retained"] != sum(
                        counts_by_kind.values()
                    ):
                        raise ValueError(f"unreconciled {side} changes")
                if not isinstance(data.get("finding_changes"), dict) or any(
                    type(v) is not int for v in data["finding_changes"].values()
                ):
                    raise ValueError("invalid change totals")
                if totals != data.get("finding_changes"):
                    raise ValueError("incorrect change totals")
                if totals["introduced"] or totals["retained"]:
                    issues.append("unresolved findings")
            if name in ("candidate.parquet", "baseline.parquet", "readback.parquet"):
                rows = pl.read_parquet(io.BytesIO(raw), columns=["kind"])
                counts = dict(rows.group_by("kind").len().iter_rows())
                declared = data["findings"].get(path.stem)
                if not isinstance(declared, dict) or any(type(n) is not int or n < 1 for n in declared.values()):
                    raise ValueError(f"invalid counts: {name}")
                if counts != data["findings"][path.stem]:
                    raise ValueError(f"incorrect finding counts: {name}")
                if counts and path.stem != "baseline":
                    issues.append(f"{path.stem} discrepancies")
    return label, issues


def main(argv: list[str] | None = None) -> int:
    """Emit JSON and return 0 for clean, 1 for review or 2 for invalid coverage."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect", nargs="+", required=True)
    parser.add_argument("--reports", nargs="+", type=Path, required=True)
    args = parser.parse_args(argv)
    expected = set(args.expect)
    if len(expected) != len(args.expect) or any(not s.strip() for s in expected):
        parser.error("expected dataset names must be distinct and nonempty")
    reports: dict[str, list[str]] = {}
    failures = []
    for folder in args.reports:
        try:
            label, issues = _receipt(folder)
            if label in reports:
                raise ValueError(f"duplicate dataset: {label}")
            reports[label] = issues
        except (
            OSError,
            TypeError,
            KeyError,
            ValueError,
            pl.exceptions.PolarsError,
            pl.exceptions.PanicException,
        ) as exc:
            failures.append({"directory": folder.name, "error": str(exc)})
    missing = sorted(expected - reports.keys())
    extra = sorted(reports.keys() - expected)
    print(
        json.dumps({"reports": reports, "missing": missing, "unexpected": extra, "invalid": failures}, sort_keys=True)
    )
    return 2 if missing or extra or failures else int(any(reports.values()))


if __name__ == "__main__":
    raise SystemExit(main())
