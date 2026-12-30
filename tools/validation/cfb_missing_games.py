"""Test NCAA coverage independently of the alternate play feed for 15 empty ESPN games.

python -m tools.validation.cfb_missing_games cfb-alternatives.csv MFB ESPN
MFB contains {pbp,drives,linescore,team_stats}/parquet. ESPN contains
json/raw/GAME.json. Exit 1 indicates discrepancies, 2 invalid source files.
This command cannot substitute NCAA keys into an ESPN product. Even a match
requires independent review of scoring events, attribution and permissions.
Unverified play totals are listed separately. For gross rushing gains and
losses, ESPN supplies only a net value, so the split comparisons are NCAA-only.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
from collections import defaultdict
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


def _integer(value: object) -> int:
    """Box totals and identifiers must not round fractional values or accept booleans."""
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"-?[0-9]+", value.strip()):
        return int(value)
    raise ValueError("invalid integer in source data")


def _offense(rows: list[Row], flags: set[str]) -> dict[str, int | None]:
    """Keep independent counts when only one family of stats lacks evidence."""
    passes = [p for p in rows if p["play_type"] == "pass"]
    rushes = [p for p in rows if p["play_type"] in _RUSH]
    totals: dict[str, int | None] = dict.fromkeys((*_STATS, "Net Rush Yards"))
    if all(type(p["no_play"]) is bool for p in passes):
        attempts = [p for p in passes if not p["no_play"]]
        totals["Pass Attempts"] = len(attempts)
        if all(type(p["pass_complete"]) is bool for p in attempts):
            completed = [p for p in attempts if p["pass_complete"]]
            totals["Completions"] = len(completed)
            if all(type(p["yards_gained"]) is int for p in completed):
                totals["Pass Yards"] = sum(p["yards_gained"] for p in completed)
            else:
                flags.add("unknown yardage")
        else:
            flags.add("unknown completion status")
    if all(type(p["no_play"]) is bool for p in rushes):
        yards = [p["yards_gained"] for p in rushes if not p["no_play"]]
        totals["Rush Attempts"] = len(yards)
        if all(type(y) is int for y in yards):
            totals["Rush Yds Gained"] = sum(y for y in yards if y > 0)
            totals["Rush Yds Lost"] = -sum(y for y in yards if y < 0)
            totals["Net Rush Yards"] = sum(yards)
        else:
            flags.add("unknown yardage")
    return totals


def _boxes(side: str, rows: list[Row], team: Row) -> tuple[dict[str, int], dict[str, int]]:
    column = side + "_value"
    totals = [r for r in rows if r["period"] == "total" and r["stat"] in _STATS]
    box = {r["stat"]: _integer(r[column]) for r in totals}
    _require(len(totals) == len(box) == len(_STATS), "missing or repeated NCAA totals")
    _require(
        0 <= box["Completions"] <= box["Pass Attempts"] and all(box[k] >= 0 for k in _STATS[3:]), "invalid NCAA totals"
    )
    box["Net Rush Yards"] = box["Rush Yds Gained"] - box["Rush Yds Lost"]
    espn = {r["name"]: r["displayValue"] for r in team["statistics"]}
    _require(len(espn) == len(team["statistics"]), "duplicate ESPN total")
    completed, attempts = map(_integer, espn["completionAttempts"].split("/"))
    rushes = _integer(espn["rushingAttempts"])
    _require(0 <= completed <= attempts and rushes >= 0, "invalid ESPN totals")
    return box, {
        "Pass Attempts": attempts,
        "Completions": completed,
        "Pass Yards": _integer(espn["netPassingYards"]),
        "Rush Attempts": rushes,
        "Net Rush Yards": _integer(espn["rushingYards"]),
    }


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


def _early_endings(live: list[Row]) -> list[int]:
    """An apparent end followed by another live snap needs possession review."""
    last = max((p["play_number"] for p in live), default=None)
    return sorted(
        p["play_number"]
        for p in live
        if p["play_number"] != last
        and (p["is_touchdown"] is True or p["fg_made"] is True or p["turnover_type"] in {"downs", "interception"})
    )


def _snap_conflicts(play: Row) -> list[str]:
    """Check the recorded snap, leaving official totals and adjudication to the caller."""
    kind = play["play_type"]
    if play["no_play"] is not False or kind not in _SNAPS:
        return []
    issues = []
    if type(play["down"]) is not int or not 1 <= play["down"] <= 4:
        issues.append("invalid_snap_down")
    if kind != "pass" and play.get("pass_complete") is True:
        issues.append("completion_on_non_pass")
    # Return and enforcement yardage need not describe the offensive action.
    if play["penalty_flag"] is False and play["turnover_type"] is None:
        yards = play.get("yards_gained")
        if kind == "pass" and play.get("pass_complete") is False:
            if type(yards) is int and yards != 0:
                issues.append("incomplete_pass_yardage")
            if play["is_touchdown"] is True:
                issues.append("incomplete_pass_touchdown")
        if kind == "sack" and type(yards) is int and yards > 0:
            issues.append("positive_sack_yardage")
    return issues


def _drive_flags(drive: Row, rows: list[Row]) -> set[str]:
    """Check the independent drive summary, including kicks outside offensive totals."""
    live = [p for p in rows if p["no_play"] is False and p["play_type"] in _SNAPS]
    # NCAA counts field goals as plays, but excludes punts and conversions.
    count = sum(p["play_type"] != "punt" for p in live)
    flags = set()
    for play in live:
        flags.update(_snap_conflicts(play))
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
    # Kent State drive 27 has a trailing drive_start *after* the fourth-down
    # penalty. Require one opening marker and none between snaps.
    snaps = [p["play_number"] for p in rows if p["play_type"] in _SNAPS]
    starts = [p["play_number"] for p in rows if p["play_type"] == "drive_start"]
    if snaps:
        first_snap, last_snap = min(snaps), max(snaps)
        if sum(i < first_snap for i in starts) != 1 or any(first_snap <= i <= last_snap for i in starts):
            flags.add("drive_start")
    if _early_endings(live):
        flags.add("premature_ending")
    if any(
        p["turnover_type"] == "interception" and (p["play_type"] != "pass" or p.get("pass_complete") is True)
        for p in live
    ):
        flags.add("interception_conflict")
    if any(p.get("fg_made") is True and p["play_type"] != "field_goal" for p in live):
        flags.add("field_goal_conflict")
    if not evidence.get(end, False):
        flags.add("drive_ending")
    return flags


def _drive_evidence(drive: Row, rows: list[Row], issues: set[str]) -> Row:
    """Keep the last snap, including a nullified fourth-down attempt, beside the expected result."""
    snaps = [p for p in rows if p["play_type"] in _SNAPS]
    terminal = max((p["play_number"] for p in snaps), default=None)
    # A known snap with an unknown live flag leaves that family unverified.
    # An unexplained gap could affect either rushing or passing.
    counted = [p for p in snaps if p["play_type"] != "punt"]
    minimum = sum(p["no_play"] is False for p in counted)
    maximum = sum(p["no_play"] is not True for p in counted)
    expected = drive["n_plays"]
    fields = ("play_number", "play_type", "down", "no_play", "penalty_flag", "turnover_type")
    return {
        "drive_number": drive["drive_number"],
        "team": drive["team"],
        "expected": drive["end_how"],
        "unexplained_play_count": type(expected) is not int or not minimum <= expected <= maximum,
        "flags": sorted(issues),
        "drive_starts": sorted(p["play_number"] for p in rows if p["play_type"] == "drive_start"),
        "early_endings": _early_endings([p for p in snaps if p["no_play"] is False]),
        "snap_conflicts": [
            {"play_number": p["play_number"], "issues": snap_issues}
            for p in sorted(snaps, key=lambda row: row["play_number"])
            if (snap_issues := _snap_conflicts(p))
        ],
        "unknown_live_plays": sorted(p["play_number"] for p in snaps if type(p["no_play"]) is not bool),
        "last_snaps": [{k: p[k] for k in fields} for p in snaps if p["play_number"] == terminal],
    }


def _drives(
    tables: dict[str, list[Row]], teams: tuple[str, str], last: int, flags: set[str]
) -> tuple[list[int], list[Row]]:
    drives = tables["drives"]
    plays = tables["pbp"]
    _require(
        all(type(r[k]) is int and r[k] > 0 for r in drives for k in ("drive_number", "period"))
        and all(type(r[k]) is int and r[k] > 0 for r in plays for k in ("drive_number", "play_number")),
        "invalid drive or play coordinates",
    )
    by_drive = {d["drive_number"]: d for d in drives}
    if sorted(d["drive_number"] for d in drives) != list(range(1, len(drives) + 1)):
        flags.add("drive_sequence")
    periods_by_drive = [by_drive[i]["period"] for i in sorted(by_drive)]
    if periods_by_drive != sorted(periods_by_drive):
        flags.add("period_order")
    if {d["period"] for d in drives} != set(range(1, last + 1)):
        flags.add("drive_periods")
    grouped: dict[int, list[Row]] = defaultdict(list)
    for play in plays:
        grouped[play["drive_number"]].append(play)
    absent = sorted(by_drive.keys() - grouped.keys())
    if grouped.keys() != by_drive.keys():
        flags.add("drive_coverage")
    broken = {
        number
        for number, group in grouped.items()
        if sorted(p["play_number"] for p in group) != list(range(1, len(group) + 1))
    }
    if broken:
        flags.add("play_sequence")
    if any(not p["description_length"] or not p["play_type"] for p in plays):
        flags.add("missing_description")
    for p in plays:
        drive = by_drive.get(p["drive_number"])
        if not drive or drive["team"] != p["offense"] or _school(p["offense"]) not in teams:
            flags.add("offense")
    drive_issues = []
    for number, drive in sorted(by_drive.items()):
        sequence_rows = grouped.get(number, [])
        issues = _drive_flags(drive, sequence_rows)
        if number in broken:
            issues.add("play_sequence")
        if issues:
            flags.update(issues)
            drive_issues.append(_drive_evidence(drive, sequence_rows, issues))
    return absent, drive_issues


def _compare(summary: Row, espn: Row, tables: dict[str, list[Row]]) -> Row:
    game = _integer(summary["game_id"])
    teams = PANEL[game]
    flags = set()
    contest_ids = {r["contest_id"] for records in tables.values() for r in records}
    _require(len(contest_ids) == 1 and all(contest_ids), "conflicting contest IDs")
    _require(all(_integer(r["contest_id"]) > 0 for records in tables.values() for r in records), "invalid contest ID")
    _require(all(tables.values()), "missing game in NCAA archive")
    _require(_integer(espn["header"]["id"]) == game, "wrong ESPN game")
    last = _integer(summary["last_period"])
    _require(last in (4, 5) and summary["status"] == "STATUS_FINAL", "unexpected period or status")
    periods = ["1", "2", "3", "4", "1OT"][:last]
    (competition,) = espn["header"]["competitions"]
    if "id" in competition and _integer(competition["id"]) != game:
        flags.add("competition_identity")
    if "status" in competition:
        status = competition["status"]
        kind = status.get("type") if isinstance(status, dict) else None
        if not isinstance(kind, dict) or kind.get("completed") is not True or kind.get("state") != "post":
            flags.add("unconfirmed_final")
        if not isinstance(status, dict) or type(status.get("period")) is not int or status["period"] != last:
            flags.add("final_period")
    if any(
        "espn_game_id" in row and _integer(row["espn_game_id"]) != game
        for records in tables.values()
        for row in records
    ):
        flags.add("crosswalk_game")
    competitors = competition["competitors"]
    boxes = espn["boxscore"]["teams"]
    _require(len(competitors) == len(boxes) == 2, "incorrect ESPN side count")
    for pair in (competitors, boxes):
        ids = {_integer(item["team"]["id"]) for item in pair}
        _require(len(ids) == 2 and min(ids) > 0, "invalid or repeated ESPN team ID")
    lines = tables["linescore"]
    if len(lines) != 2 * last:
        flags.add("period_count")
    absent, drive_issues = _drives(tables, teams, last, flags)
    plays = tables["pbp"]
    deltas = []
    unverified = []
    # Keep the observed subtotals, but do not present them as complete game totals.
    suspect = {d["drive_number"] for d in drive_issues if d["unexplained_play_count"] or "play_sequence" in d["flags"]}
    suspect.update(absent)
    partial = {_school(d["team"]) for d in tables["drives"] if d["drive_number"] in suspect}
    partial.update(_school(p["offense"]) for p in plays if p["drive_number"] in suspect)
    if flags.intersection({"offense", "drive_sequence"}):
        partial.update(teams)
    for side, name in zip(_SIDES, teams, strict=True):
        (competitor,) = [t for t in competitors if t["homeAway"] == side]
        (box,) = [t for t in boxes if t["homeAway"] == side]
        score = _integer(summary[side + "_score"])
        other = _integer(summary["away_score" if side == "home" else "home_score"])
        if score == other or ("winner" in competitor and competitor["winner"] is not (score > other)):
            flags.add("final_winner")
        if (
            competitor["team"]["id"] != box["team"]["id"]
            or competitor["team"]["displayName"] != summary[side + "_team"]
            or _integer(competitor["score"]) != score
            or not summary[side + "_team"].startswith(name + " ")
        ):
            flags.add("espn_identity")
        line = [r for r in lines if r["home_away"] == side]
        if sorted(r["period"] for r in line) != sorted(periods) or any(_school(r["team"]) != name for r in line):
            flags.add("linescore_identity")
        if (
            any(type(r["final"]) is not int or r["final"] != score or _integer(r["points"]) < 0 for r in line)
            or sum(_integer(r["points"]) for r in line) != score
        ):
            flags.add("final_score")
        if any(_school(r[side + "_team"]) != name for r in tables["team_stats"]):
            flags.add("box_identity")
        live = [p for p in plays if _school(p["offense"]) == name and p["play_type"] in _RUSH | {"pass"}]
        # Preserve unknown snap status even on an orphan drive.
        if any(not isinstance(p["no_play"], bool) for p in live):
            flags.add("unknown_live_status")
        ncaa, provider = _boxes(side, tables["team_stats"], box)
        actual = _offense(live, flags)
        for stat, observed in actual.items():
            official, independent = ncaa[stat], provider.get(stat)
            if observed is None or name in partial:
                unverified.append({"side": side, "stat": stat})
            if (observed is not None and observed != official) or (independent is not None and official != independent):
                flags.add("box_totals")
                deltas.append({"side": side, "stat": stat, "plays": observed, "ncaa": official, "espn": independent})
    return {
        "contest_id": next(iter(contest_ids)),
        "drives": len(tables["drives"]),
        "plays": len(plays),
        "missing_drives": absent,
        "drive_issues": drive_issues,
        "flags": sorted(flags),
        "differences": deltas,
        "unverified_totals": unverified,
    }


def audit(panel: Path, ncaa: Path, espn: Path) -> Row:
    summaries = _rows(panel, "game_id")
    _require(sorted(_integer(r["game_id"]) for r in summaries) == sorted(PANEL), "unexpected CFB panel")
    results = {}
    errors = {}
    for year in (2024, 2025):
        games = {r["game_id"]: r for r in summaries if _integer(r["season"]) == year}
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
