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

from tools.validation.release_check import (
    coverage_controls,
    coverage_tables,
    finding_changes,
    read_input,
    reconcile_inputs,
)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate receipt field")
    return result


def _contract(data: dict[str, Any]) -> list[str]:
    for revision in ("producer", "library"):
        if not isinstance(data.get(revision), str) or not re.fullmatch("[0-9a-f]{40}", data[revision]):
            raise ValueError(f"invalid {revision} commit")
    stats = data.get("stats")
    if (
        data.get("level") not in ("team", "player")
        or not isinstance(stats, list)
        or not stats
        or any(not isinstance(s, str) or not re.fullmatch("[a-zA-Z][a-zA-Z_0-9]*", s) for s in stats)
        or len(stats) != len(set(stats))
    ):
        raise ValueError("invalid level or statistics")
    return stats


def _plan(path: Path, expected: set[str]) -> dict[str, dict[str, Any]]:
    """Load a separately maintained release plan. Never infer the plan from the receipts."""
    plan = json.loads(path.read_bytes(), object_pairs_hook=_unique)
    if not isinstance(plan, dict) or set(plan) != expected:
        raise ValueError("plan must cover exactly the expected datasets")
    for dataset, spec in plan.items():
        if not isinstance(spec, dict) or set(spec) != {"producer", "library", "model", "level", "stats"}:
            raise ValueError(f"incomplete plan for {dataset}")
        _contract(spec)
        if spec["model"] is not None and (not isinstance(spec["model"], str) or not spec["model"].strip()):
            raise ValueError(f"invalid plan model for {dataset}")
    return plan


def _verify_sources(folder: Path, inputs: dict) -> dict[str, pl.DataFrame]:
    """Read only fixed role names beneath this report, never paths from JSON."""
    root = folder / "inputs"
    if root.is_symlink() or not root.is_dir() or root.resolve().parent != folder.resolve():
        raise ValueError("missing or indirect input directory")
    expected = {name + ".parquet" for name in inputs}
    if {p.name for p in root.iterdir() if p.suffix.lower() == ".parquet"} != expected:
        raise ValueError("source inventory differs from receipt")
    frames = {}
    seen: list[Path] = []
    for name in inputs:
        path = root / (name + ".parquet")
        if path.is_symlink() or not path.is_file() or any(path.samefile(prev) for prev in seen):
            raise ValueError(f"expected a distinct local file for {name}")
        seen.append(path)
        frames[name], meta = read_input(path)
        for field in ("sha256", "rows", "schema"):
            if meta.get(field) != inputs[name][field]:
                raise ValueError(f"{name} {field} differs from source")
    return frames


def _impact(rows: pl.DataFrame) -> dict[str, Any]:
    """Separate affected games, attribution gaps and statistic-specific discrepancies."""
    identified = rows.filter(pl.col("game_id").is_not_null())
    groups = rows.group_by("kind", "stat").len().sort("kind", "stat")
    return {
        "finding_rows": rows.height,
        "affected_games": identified["game_id"].n_unique(),
        "missing_game_id": rows.height - identified.height,
        "by_kind_and_stat": groups.to_dicts(),
        "game_sample": sorted(str(g) for g in identified["game_id"].unique())[:10],
    }


def _receipt(
    folder: Path, plan: dict[str, dict[str, Any]] | None = None, verify_inputs: bool = False
) -> tuple[str, list[str], dict[str, Any]]:
    data = json.loads((folder / "manifest.json").read_bytes(), object_pairs_hook=_unique)
    if not isinstance(data, dict) or type(data.get("version")) is not int or data["version"] != 1:
        raise ValueError("unsupported receipt")
    label = data["dataset"]
    if not isinstance(label, str) or not label.strip():
        raise ValueError("missing dataset")
    stats = _contract(data)
    issues = []
    if plan and label in plan:
        for field, value in plan[label].items():
            if field == "stats":
                if set(value) != set(stats):
                    issues.append("plan mismatch: stats")
            elif field not in data or data[field] != value:
                issues.append(f"plan mismatch: {field}")
    if data["status"] != "clean" or data["controls"] != []:
        issues.append("review")
    inputs = data["inputs"]
    if not isinstance(inputs, dict) or not all(
        isinstance(inputs.get(k), dict) for k in ("candidate", "official", "baseline", "finals")
    ):
        raise ValueError("incomplete input metadata")
    if inputs.keys() - {"candidate", "baseline", "official", "finals", "expected_keys", "team_totals", "readback"}:
        raise ValueError("unknown release input")
    if "team_totals" in inputs and ("expected_keys" not in inputs or data["level"] != "player"):
        raise ValueError("team totals require independent player keys")
    for name, source in inputs.items():
        if (
            not isinstance(source, dict)
            or not isinstance(source.get("sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", source["sha256"])
        ):
            raise ValueError(f"bad input digest for {name}")
        if (
            type(source.get("rows")) is not int
            or source["rows"] < (0 if name == "baseline" else 1)
            or not source.get("schema")
        ):
            raise ValueError(f"bad input metadata for {name}")
        schema = source["schema"]
        if not isinstance(schema, list) or any(
            not isinstance(pair, list) or len(pair) != 2 or any(not isinstance(s, str) or not s.strip() for s in pair)
            for pair in schema
        ):
            raise ValueError(f"invalid schema for {name}")
        names = {pair[0] for pair in schema}
        required_names = {"game_id"}
        if name in ("candidate", "baseline", "official", "readback"):
            required_names.update(["team_id", *stats])
            if data["level"] == "player":
                required_names.add("player_id")
        if name == "expected_keys":
            required_names.add("team_id")
            if data["level"] == "player":
                required_names.add("player_id")
        if name == "team_totals":
            required_names.update(["team_id", *stats])
        if len(names) != len(schema) or not required_names <= names:
            raise ValueError(f"missing or duplicate columns for {name}")
    sources = _verify_sources(folder, inputs) if verify_inputs else None
    candidate = inputs["candidate"]
    for role, fields in (
        ("finals", ["game_id"]),
        ("expected_keys", ["game_id", "team_id", "player_id"]),
        ("team_totals", ["game_id", "team_id"]),
    ):
        if role not in inputs:
            continue
        types = dict(inputs[role]["schema"])
        for key in fields:
            if key == "player_id" and data["level"] != "player":
                continue
            if types[key] != dict(candidate["schema"])[key]:
                issues.append(f"{role} key type mismatch: {key}")
    sides = 2 * inputs["finals"]["rows"]
    if data["level"] == "team" and candidate["rows"] != sides:
        issues.append("unexpected team coverage")
    if "team_totals" in inputs and inputs["team_totals"]["rows"] != sides:
        issues.append("incomplete team totals")
    if "expected_keys" in inputs and inputs["expected_keys"]["rows"] != candidate["rows"]:
        issues.append("participant coverage mismatch")
    if inputs["baseline"]["schema"] != inputs["candidate"]["schema"]:
        issues.append("schema changed")
    if data["readback_checked"] is not True or "readback" not in inputs or inputs["candidate"] != inputs["readback"]:
        issues.append("unverified readback")
    outputs = data.get("outputs")
    if not isinstance(data.get("findings"), dict):
        raise ValueError("missing finding counts")
    impact: dict[str, Any] = {}
    if outputs is None:
        issues.append("legacy receipt without digests")
    else:
        actual = {p.name for p in folder.glob("*.parquet")}
        required = {"candidate.parquet", "baseline.parquet", "finding-changes.parquet"}
        if "readback" in inputs:
            required.add("readback.parquet")
        if not isinstance(outputs, dict) or set(outputs) != actual or not required <= actual:
            raise ValueError("incomplete evidence inventory")
        control_tables = coverage_tables(sources, data["level"] == "player") if sources is not None else {}
        if sources is not None and actual - required != control_tables.keys():
            raise ValueError("incorrect coverage evidence inventory")
        if actual - required:
            issues.append("additional control evidence")
        sides = {"candidate", "baseline"} | ({"readback"} if "readback" in inputs else set())
        if set(data["findings"]) != sides:
            raise ValueError("incorrect finding inventory")
        details: dict[str, pl.DataFrame] = {}
        keys = ["game_id", "team_id"] + (["player_id"] if data["level"] == "player" else [])
        for name in sorted(actual):
            path = folder / name
            if path.is_symlink() or not path.is_file():
                raise ValueError("expected a local detail file")
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != outputs[name]:
                raise ValueError(f"changed evidence: {name}")
            if name in control_tables:
                supplied = pl.read_parquet(io.BytesIO(raw))
                original = control_tables[name]
                if supplied.schema != original.schema or not supplied.equals(original):
                    raise ValueError(f"changed coverage evidence: {name}")
            if name == "finding-changes.parquet":
                details["changes"] = pl.read_parquet(io.BytesIO(raw))
            if path.stem in sides:
                rows = pl.read_parquet(io.BytesIO(raw))
                if rows.columns != [*keys, "kind", "stat", "official", "rebuilt"]:
                    raise ValueError(f"invalid finding columns: {name}")
                if rows["kind"].null_count() or not rows["stat"].drop_nulls().is_in(stats).all():
                    raise ValueError(f"invalid finding classification: {name}")
                details[path.stem] = rows
                counts = dict(rows.group_by("kind").len().iter_rows())
                declared = data["findings"].get(path.stem)
                if not isinstance(declared, dict) or any(type(n) is not int or n < 1 for n in declared.values()):
                    raise ValueError(f"invalid counts: {name}")
                if counts != data["findings"][path.stem]:
                    raise ValueError(f"incorrect finding counts: {name}")
                if counts and path.stem != "baseline":
                    issues.append(f"{path.stem} discrepancies")
        if sources is not None:
            replay = reconcile_inputs(sources, stats, data["level"] == "player")
            for role, actual_rows in replay.items():
                reported = details[role]
                columns = actual_rows.columns
                if reported.schema != actual_rows.schema or not reported.sort(columns).equals(
                    actual_rows.sort(columns)
                ):
                    raise ValueError(f"stale findings for {role}")
            controls = coverage_controls(
                inputs["candidate"]["schema"] != inputs["baseline"]["schema"],
                "readback" in inputs and inputs["candidate"]["sha256"] != inputs["readback"]["sha256"],
                control_tables,
            )
            if data["controls"] != controls:
                raise ValueError("receipt controls disagree with replay")
            status = (
                "review"
                if controls or replay["candidate"].height or ("readback" in replay and replay["readback"].height)
                else "clean"
            )
            if data["status"] != status:
                raise ValueError("receipt status disagrees with replay")
        # Counts can agree after a finding moves to another team or player.
        # Rebuild the full multiset, including null keys and repeated findings.
        expected = finding_changes(details)
        changes = details["changes"]
        if changes.schema != expected.schema or not changes.equals(expected):
            raise ValueError("finding changes disagree with the evidence")
        totals = {k: int(expected[k].sum()) for k in ("introduced", "retained", "disappeared")}
        declared_totals = data.get("finding_changes")
        if totals != declared_totals or any(type(v) is not int for v in declared_totals.values()):
            raise ValueError("incorrect change totals")
        if totals["introduced"] or totals["retained"]:
            issues.append("unresolved findings")
        impact = {role: _impact(details[role]) for role in sides}
    return label, issues, impact


def main(argv: list[str] | None = None) -> int:
    """Emit JSON and return 0 for clean, 1 for review or 2 for invalid coverage."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--verify-inputs", action="store_true", help="Recheck each report against its inputs/ directory"
    )
    parser.add_argument("--expect", nargs="+", required=True)
    parser.add_argument(
        "--plan", type=Path, help="Independent JSON plan of revisions, model, level and statistics by dataset"
    )
    parser.add_argument("--reports", nargs="+", type=Path, required=True)
    args = parser.parse_args(argv)
    expected = set(args.expect)
    if len(expected) != len(args.expect) or any(not s.strip() for s in expected):
        parser.error("expected dataset names must be distinct and nonempty")
    reports: dict[str, list[str]] = {}
    impact: dict[str, dict[str, Any]] = {}
    failures = []
    plan = None
    if args.plan is not None:
        try:
            plan = _plan(args.plan, expected)
        except (ValueError, OSError) as exc:
            failures.append({"plan": args.plan.name, "error": str(exc)})
    for folder in args.reports:
        try:
            label, issues, detail = _receipt(folder, plan, args.verify_inputs)
            if label in reports:
                raise ValueError(f"duplicate dataset: {label}")
            reports[label] = issues
            impact[label] = detail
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
        json.dumps(
            {"reports": reports, "impact": impact, "missing": missing, "unexpected": extra, "invalid": failures},
            sort_keys=True,
        )
    )
    return 2 if missing or extra or failures else int(any(reports.values()))


if __name__ == "__main__":
    raise SystemExit(main())
