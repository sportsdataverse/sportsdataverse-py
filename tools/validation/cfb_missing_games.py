"""Test NCAA coverage independently of the alternate play feed for 15 empty ESPN games.

python -m tools.validation.cfb_missing_games cfb-alternatives.csv MFB ESPN
MFB contains {pbp,drives,linescore,team_stats}/parquet. ESPN contains
json/raw/GAME.json. Exit 1 indicates discrepancies, 2 invalid source files.
This command cannot substitute NCAA keys into an ESPN product. Even a match
requires independent review of scoring events, attribution and permissions.
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl

from tools.validation.football_preflight import PANEL, _require, _rows

_FIELDS = {
    "drives": ("drive_number", "period", "team", "n_plays", "end_how"),
    "linescore": ("team", "home_away", "period", "points", "final"),
    "team_stats": ("period", "stat", "home_team", "away_team", "home_value", "away_value"),
    "pbp": (
        "drive_number",
        "play_number",
        "offense",
        "play_type",
        "no_play",
        "yards_gained",
        "pass_complete",
        "penalty_flag",
        "turnover_type",
        "is_touchdown",
        "fg_made",
        "down",
        "play_text",
    ),
}
_SIDES = ("home", "away")
_RUSH = {"rush", "sack", "kneel"}
_SNAPS = _RUSH | {"pass", "punt", "field_goal"}
_STATS = ("Pass Attempts", "Completions", "Pass Yards", "Rush Attempts", "Rush Yds Gained", "Rush Yds Lost")
Row = dict[str, Any]


def _school(label: str) -> str:
    return label.removesuffix(" St.") + " State" if label.endswith(" St.") else label.replace(" Mich.", " Michigan")


def _offense(rows: list[Row]) -> tuple[int, ...]:
    passes = [p for p in rows if p["play_type"] == "pass"]
    rushes = [p for p in rows if p["play_type"] in _RUSH]
    _require(all(isinstance(p["pass_complete"], bool) for p in passes), "unknown completion status")
    completed = [p for p in passes if p["pass_complete"]]
    _require(all(type(p["yards_gained"]) is int for p in completed + rushes), "unknown yardage")
    return (
        len(passes),
        len(completed),
        sum(p["yards_gained"] for p in completed),
        len(rushes),
        sum(p["yards_gained"] for p in rushes),
    )


def _boxes(side: str, rows: list[Row], team: Row) -> tuple[tuple[int, ...], tuple[int, ...]]:
    column = side + "_value"
    totals = [r for r in rows if r["period"] == "total" and r["stat"] in _STATS]
    box = {r["stat"]: int(r[column]) for r in totals}
    _require(len(totals) == len(box) == len(_STATS), "missing or repeated NCAA totals")
    _require(
        0 <= box["Completions"] <= box["Pass Attempts"] and all(box[k] >= 0 for k in _STATS[3:]), "invalid NCAA totals"
    )
    ncaa = tuple(box[k] for k in _STATS[:4]) + (box["Rush Yds Gained"] - box["Rush Yds Lost"],)
    espn = {r["name"]: r["displayValue"] for r in team["statistics"]}
    _require(len(espn) == len(team["statistics"]), "duplicate ESPN total")
    completed, attempts = map(int, espn["completionAttempts"].split("/"))
    return ncaa, (
        attempts,
        completed,
        int(espn["netPassingYards"]),
        int(espn["rushingAttempts"]),
        int(espn["rushingYards"]),
    )


def _lost_on_downs(rows: list[Row]) -> bool:
    # An enforced penalty on fourth down may end possession without
    # contributing a live pass or rush (Kent State, 401644689 drive 27).
    snaps = [p for p in rows if p["play_type"] in _SNAPS]
    last = max(snaps, key=lambda p: p["play_number"], default={})
    return bool(
        last.get("turnover_type") == "downs"
        and last.get("down") == 4
        and last.get("play_type") in _RUSH | {"pass"}
        and (last.get("no_play") is False or (last.get("no_play") is True and last.get("penalty_flag") is True))
    )


def _drive_flags(drive: Row, rows: list[Row]) -> set[str]:
    """Check the independent drive summary, including kicks outside offensive totals."""
    live = [p for p in rows if p["no_play"] is False and p["play_type"] in _SNAPS]
    # NCAA counts field goals as plays, but excludes punts and conversions.
    count = sum(p["play_type"] != "punt" for p in live)
    flags = set()
    if type(drive["n_plays"]) is not int or count != drive["n_plays"]:
        flags.add("drive_play_count")
    last = max(live, key=lambda p: p["play_number"], default={})
    kind = last.get("play_type")
    end = drive["end_how"]
    evidence = {
        "PUNT": kind == "punt",
        "FG": kind == "field_goal" and last.get("fg_made") is True,
        "FGA": kind == "field_goal" and last.get("fg_made") is False,
        "HALF": any(p["play_type"] == "period_marker" and p["play_number"] > last.get("play_number", 0) for p in rows),
        "TD": last.get("is_touchdown") is True,
        "INT": last.get("turnover_type") == "interception",
        "FUMB": last.get("turnover_type") == "fumble",
        "DOWNS": _lost_on_downs(rows),
    }
    if any(p["play_type"] in _SNAPS and type(p["no_play"]) is not bool for p in rows):
        flags.add("unknown_live_status")
    if not evidence.get(end, False):
        flags.add("drive_ending")
    return flags


def _drive_evidence(drive: Row, rows: list[Row], issues: set[str]) -> Row:
    """Keep the last snap, including a nullified fourth-down attempt, beside the expected result."""
    snaps = [p for p in rows if p["play_type"] in _SNAPS]
    terminal = max((p["play_number"] for p in snaps), default=None)
    fields = ("play_number", "play_type", "down", "no_play", "penalty_flag", "turnover_type")
    return {
        "drive_number": drive["drive_number"],
        "team": drive["team"],
        "expected": drive["end_how"],
        "flags": sorted(issues),
        "unknown_live_plays": sorted(p["play_number"] for p in snaps if type(p["no_play"]) is not bool),
        "last_snaps": [{k: p[k] for k in fields} for p in snaps if p["play_number"] == terminal],
    }


def _compare(summary: Row, espn: Row, tables: dict[str, list[Row]]) -> Row:
    game = int(summary["game_id"])
    teams = PANEL[game]
    flags = set()
    contest_ids = {r["contest_id"] for records in tables.values() for r in records}
    _require(len(contest_ids) == 1 and all(contest_ids), "conflicting contest IDs")
    _require(all(tables.values()), "missing game in NCAA archive")
    _require(int(espn["header"]["id"]) == game, "wrong ESPN game")
    last = int(summary["last_period"])
    _require(last in (4, 5) and summary["status"] == "STATUS_FINAL", "unexpected period or status")
    periods = ["1", "2", "3", "4", "1OT"][:last]
    competitors = espn["header"]["competitions"][0]["competitors"]
    boxes = espn["boxscore"]["teams"]
    _require(len(competitors) == len(boxes) == 2, "incorrect ESPN side count")
    lines = tables["linescore"]
    if len(lines) != 2 * last:
        flags.add("period_count")
    drives = tables["drives"]
    by_drive = {d["drive_number"]: d for d in drives}
    if sorted(d["drive_number"] for d in drives) != list(range(1, len(drives) + 1)):
        flags.add("drive_sequence")
    periods_by_drive = [by_drive[i]["period"] for i in sorted(by_drive)]
    if periods_by_drive != sorted(periods_by_drive):
        flags.add("period_order")
    if {d["period"] for d in drives} != set(range(1, last + 1)):
        flags.add("drive_periods")
    plays = tables["pbp"]
    counts = Counter(p["drive_number"] for p in plays)
    absent = sorted(set(by_drive) - set(counts))
    if absent or counts.keys() != by_drive.keys():
        flags.add("drive_coverage")
    sequence = sorted((p["drive_number"], p["play_number"]) for p in plays)
    if sequence != [(d, i) for d in sorted(counts) for i in range(1, counts[d] + 1)]:
        flags.add("play_sequence")
    if any(not p["description_length"] or not p["play_type"] for p in plays):
        flags.add("missing_description")
    for p in plays:
        drive = by_drive.get(p["drive_number"])
        if not drive or drive["team"] != p["offense"] or _school(p["offense"]) not in teams:
            flags.add("offense")
    drive_issues = []
    for number, drive in sorted(by_drive.items()):
        sequence_rows = [p for p in plays if p["drive_number"] == number]
        issues = _drive_flags(drive, sequence_rows)
        if issues:
            flags.update(issues)
            drive_issues.append(_drive_evidence(drive, sequence_rows, issues))
    deltas = []
    for side, name in zip(_SIDES, teams, strict=True):
        (competitor,) = [t for t in competitors if t["homeAway"] == side]
        (box,) = [t for t in boxes if t["homeAway"] == side]
        score = int(summary[side + "_score"])
        if (
            competitor["team"]["id"] != box["team"]["id"]
            or competitor["team"]["displayName"] != summary[side + "_team"]
            or int(competitor["score"]) != score
            or not summary[side + "_team"].startswith(name + " ")
        ):
            flags.add("espn_identity")
        line = [r for r in lines if r["home_away"] == side]
        if sorted(r["period"] for r in line) != sorted(periods) or any(_school(r["team"]) != name for r in line):
            flags.add("linescore_identity")
        if (
            any(r["final"] != score or int(r["points"]) < 0 for r in line)
            or sum(int(r["points"]) for r in line) != score
        ):
            flags.add("final_score")
        if any(_school(r[side + "_team"]) != name for r in tables["team_stats"]):
            flags.add("box_identity")
        live = [p for p in plays if _school(p["offense"]) == name and p["play_type"] in _RUSH | {"pass"}]
        # Keep the game-level alert even when the snap's drive is itself missing.
        if any(not isinstance(p["no_play"], bool) for p in live):
            flags.add("unknown_live_status")
        ncaa, provider = _boxes(side, tables["team_stats"], box)
        try:
            actual = _offense([p for p in live if p["no_play"] is False])
        except ValueError as exc:
            flags.add(str(exc))
            continue
        for stat, a, b, c in zip((*_STATS[:4], "Net Rush Yards"), actual, ncaa, provider, strict=True):
            if a != b or b != c:
                flags.add("box_totals")
                deltas.append({"side": side, "stat": stat, "plays": a, "ncaa": b, "espn": c})
    return {
        "contest_id": next(iter(contest_ids)),
        "drives": len(drives),
        "plays": len(plays),
        "missing_drives": absent,
        "drive_issues": drive_issues,
        "flags": sorted(flags),
        "differences": deltas,
    }


def audit(panel: Path, ncaa: Path, espn: Path) -> Row:
    summaries = _rows(panel, "game_id")
    _require(sorted(int(r["game_id"]) for r in summaries) == sorted(PANEL), "unexpected CFB panel")
    results = {}
    errors = {}
    for year in (2024, 2025):
        games = {r["game_id"]: r for r in summaries if int(r["season"]) == year}
        tables = {}
        for table, fields in _FIELDS.items():
            file = ncaa / table / "parquet" / f"ncaa_mfb_{table}_{year}.parquet"
            tables[table] = (
                pl.scan_parquet(file)
                .filter(pl.col("espn_game_id").cast(pl.String).is_in(list(games)) & (pl.col("season") == year))
                .select("contest_id", pl.col("espn_game_id").cast(pl.String), *fields)
                .collect()
            )
        tables["pbp"] = (
            tables["pbp"]
            .with_columns(pl.col("play_text").str.strip_chars().str.len_chars().alias("description_length"))
            .drop("play_text")
        )
        for game, row in games.items():
            try:
                raw = json.loads((espn / "json" / "raw" / f"{int(game)}.json").read_bytes())
                data = {k: t.filter(pl.col("espn_game_id") == game).to_dicts() for k, t in tables.items()}
                results[game] = _compare(row, raw, data)
            except (ValueError, OSError, KeyError, TypeError, AttributeError, IndexError) as exc:
                errors[game] = str(exc)
    _require(len(results) + len(errors) == len(PANEL), "missing season")
    return {"games": results, "invalid": errors, "matched": sorted(g for g, r in results.items() if not r["flags"])}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("panel", "ncaa", "espn"):
        parser.add_argument(key, type=Path)
    try:
        result = audit(**vars(parser.parse_args()))
    except (OSError, KeyError, csv.Error, ValueError, pl.exceptions.PolarsError) as exc:
        parser.exit(2, f"Invalid evidence: {exc}\n")
    print(json.dumps(result, indent=2))
    return 2 if result["invalid"] else int(len(result["matched"]) != len(PANEL))


if __name__ == "__main__":
    raise SystemExit(main())
