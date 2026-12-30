"""Compare two aligned counting-stat releases with independent boxes and a final-game list.

See release-check.md for the input contract. Reads local files only. Does not
publish, bless a baseline, change a floor or suppress known discrepancies.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import sys
from pathlib import Path
from typing import Literal, TypedDict

import polars as pl

from tools.validation.box_audit import audit, save


class _Input(TypedDict):
    sha256: str
    rows: int
    schema: list[list[str]]


class _Comparison(TypedDict):
    """Manifest contract shared by the offline report and CLI exit decision."""

    version: Literal[1]
    dataset: str
    level: Literal["team", "player"]
    stats: list[str]
    producer: str
    library: str
    model: str | None
    inputs: dict[str, _Input]
    controls: list[str]
    readback_checked: bool
    finding_changes: dict[str, int]
    outputs: dict[str, str]
    findings: dict[str, dict[str, int]]
    status: Literal["review", "clean"]


def _revision(value: str) -> str:
    if not re.fullmatch("[0-9a-fA-F]{40}", value):
        raise argparse.ArgumentTypeError("supply the full commit SHA")
    return value.lower()


def read_input(path: Path) -> tuple[pl.DataFrame, _Input]:
    # Parse precisely the bytes we hash. Aligned tables, not raw play feeds.
    data = path.read_bytes()
    frame = pl.read_parquet(io.BytesIO(data))
    return frame, {
        "sha256": hashlib.sha256(data).hexdigest(),
        "rows": frame.height,
        "schema": [[k, str(v)] for k, v in frame.schema.items()],
    }


def _load(args: argparse.Namespace) -> tuple[dict[str, pl.DataFrame], dict[str, _Input]]:
    names = ["candidate", "baseline", "official", "finals"]
    names.extend(name for name in ("readback", "expected_keys", "team_totals") if getattr(args, name, None))
    frames = {}
    inputs = {}
    seen: list[Path] = []
    for name in names:
        path = getattr(args, name)
        if not path.is_file() or any(path.samefile(other) for other in seen):
            raise ValueError(f"{name} must be a separate local file")
        seen.append(path)
        frames[name], inputs[name] = read_input(path)
    return frames, inputs


def finding_changes(issues: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """Compare multisets of full findings, including repeated invalid rows and null IDs."""
    old, new = issues["baseline"], issues["candidate"]
    fields = old.columns
    combined = pl.concat(
        [
            old.with_columns(baseline=pl.lit(1), candidate=pl.lit(0)),
            new.with_columns(baseline=pl.lit(0), candidate=pl.lit(1)),
        ],
        how="vertical_relaxed",
    )
    grouped = combined.group_by(fields).agg(pl.col("baseline", "candidate").cast(pl.Int64).sum())
    return grouped.with_columns(
        retained=pl.min_horizontal("baseline", "candidate"),
        introduced=(pl.col("candidate") - pl.col("baseline")).clip(lower_bound=0),
        disappeared=(pl.col("baseline") - pl.col("candidate")).clip(lower_bound=0),
    ).sort(fields)


def reconcile_inputs(frames: dict[str, pl.DataFrame], stats: list[str], player: bool) -> dict[str, pl.DataFrame]:
    """Apply the same participant, final game and team checks during generation and replay."""
    issues = {
        name: audit(
            frames[name],
            frames["official"],
            stats,
            player=player,
            expected=frames["finals"],
            expected_keys=frames.get("expected_keys"),
            team_totals=frames.get("team_totals"),
        )
        for name in ("baseline", "candidate")
    }
    if "readback" in frames:
        issues["readback"] = audit(
            frames["readback"],
            frames["candidate"],
            stats,
            player=player,
            expected=frames["finals"],
            expected_keys=frames.get("expected_keys"),
            team_totals=frames.get("team_totals"),
        )
    return issues


def coverage_tables(frames: dict[str, pl.DataFrame], player: bool) -> dict[str, pl.DataFrame]:
    """Preserve each missing key and incomplete matchup for independent replay."""
    tables = {}
    keys = ["game_id", "team_id"] + (["player_id"] if player else [])
    # Dropping the same player from both sources is invisible to a plain
    # candidate/official join. Preserve every disappearing baseline key.
    lost = frames["baseline"].select(keys).unique().join(frames["candidate"].select(keys), on=keys, how="anti")
    if lost.height:
        tables["lost-keys.parquet"] = lost.sort(keys)
    sides = frames["candidate"].group_by("game_id").agg(pl.col("team_id").drop_nulls().n_unique().alias("teams"))
    incomplete = sides.filter(pl.col("teams") != 2)
    if incomplete.height:
        tables["team-counts.parquet"] = incomplete.sort("game_id")
    return tables


def coverage_controls(changed_schema: bool, different_bytes: bool, tables: dict[str, pl.DataFrame]) -> list[str]:
    controls = []
    if changed_schema:
        controls.append("schema_changed")
    if different_bytes:
        controls.append("readback_mismatch")
    if "lost-keys.parquet" in tables:
        controls.append("lost_baseline_keys")
    if "team-counts.parquet" in tables:
        controls.append("unexpected_team_count")
    return controls


def _compare(args: argparse.Namespace) -> _Comparison:
    frames, inputs = _load(args)
    controls_by_file = coverage_tables(frames, args.player)
    controls = coverage_controls(
        inputs["candidate"]["schema"] != inputs["baseline"]["schema"],
        "readback" in inputs and inputs["candidate"]["sha256"] != inputs["readback"]["sha256"],
        controls_by_file,
    )
    issues = reconcile_inputs(frames, args.stats, args.player)
    changes = finding_changes(issues)
    args.out.mkdir(parents=True, exist_ok=False)
    changes.write_parquet(args.out / "finding-changes.parquet")
    for name, frame in controls_by_file.items():
        frame.write_parquet(args.out / name)
    counts = {name: save(args.out / f"{name}.parquet", rows) for name, rows in issues.items()}
    return {
        "version": 1,
        "finding_changes": {k: int(changes[k].sum()) for k in ("introduced", "retained", "disappeared")},
        "outputs": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(args.out.glob("*.parquet"))},
        "dataset": args.dataset,
        "level": "player" if args.player else "team",
        "stats": args.stats,
        "producer": args.producer,
        "library": args.library,
        "model": args.model,
        "inputs": inputs,
        "controls": controls,
        "readback_checked": args.readback is not None,
        "findings": counts,
        "status": "review" if controls or counts["candidate"] or counts.get("readback") else "clean",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "official", "finals", "out"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--readback", type=Path)
    parser.add_argument("--expected-keys", type=Path, help="Independent list of game, team and any player IDs")
    parser.add_argument("--team-totals", type=Path, help="Independent team totals for additive player counts")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--producer", type=_revision, required=True)
    parser.add_argument("--library", type=_revision, required=True)
    parser.add_argument("--model")
    parser.add_argument("--player", action="store_true")
    parser.add_argument("--stats", nargs="+", required=True)
    args = parser.parse_args(argv)
    if not args.dataset.strip() or any(not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", s) for s in args.stats):
        parser.error("provide a dataset and ordinary count column names")
    try:
        report = _compare(args)
        # A directory without the final manifest is incomplete. Never reuse one.
        payload = json.dumps(report, indent=2, allow_nan=False)
        target = args.out / "manifest.json"
        partial = args.out / "manifest.tmp"
        partial.write_text(payload + "\n", encoding="utf-8")
        partial.replace(target)
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        print(f"Invalid release check: {exc}", file=sys.stderr)
        return 2
    print(json.dumps({"status": report["status"], "controls": report["controls"], "findings": report["findings"]}))
    return int(report["status"] != "clean")


if __name__ == "__main__":
    raise SystemExit(main())
