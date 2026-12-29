"""Reconcile the three CFB game usage releases without rebuilding plays.

Run python -m tools.validation.cfb_usage_release DIRECTORY SEASON. Put the
three adv_*_usage_YEAR.parquet files together. Exit 1 keeps partial or
contradictory evidence open. Exit 2 means an input could not be audited.
"""

from __future__ import annotations

import argparse
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

import polars as pl

_SHARES = {
    "targets": "target_share",
    "first_downs": "first_down_share",
    "touches": "touch_share",
    "rz_touches": "rz_touch_share",
    "rz_targets": "rz_target_share",
}
_ROLLUP = ("rushes", "targets", "touches", "first_downs", "rz_touches", "rz_targets", "so_touches", "so_targets")
_KEYS = ("game_id", "pos_team_id")


def _whole(value: object) -> bool:
    return type(value) is int and value >= 0


def _equal(value: object, expected: float | None) -> bool:
    if expected is None:
        return value is None
    return type(value) in (int, float) and math.isclose(float(value), expected, rel_tol=1e-9, abs_tol=1e-10)


def _absent_zone(row: dict, zone: str) -> bool:
    """Only the touches column is zero-filled after a missing zone join."""
    fields = ("plays", "trips", "targets", "rushes", "touchdowns", "touchdown_rate", "points", "successes", "epa")
    touches = row[zone + "_touches"]
    return _whole(touches) and touches == 0 and all(row[zone + "_" + key] is None for key in fields)


def _rates(row: dict, team: bool) -> list[str]:
    """Zone conversion uses trips for the offense, touches for an individual or position."""
    issues = []
    for zone in ("rz", "so"):
        denominator = row[zone + ("_trips" if team else "_touches")]
        scores = row[zone + "_touchdowns"]
        rate = row[zone + "_touchdown_rate"]
        if team:
            if _absent_zone(row, zone):
                continue
            plays = row[zone + "_plays"]
            if not _whole(plays) or not plays:
                issues.append(zone + "_plays")
        if not _whole(denominator) or not _whole(scores) or scores > denominator:
            issues.append(zone + "_counts")
        elif not _equal(rate, scores / denominator if denominator else None):
            issues.append(zone + "_touchdown_rate")
    tries, made = row["third_down_opportunities"], row["third_down_conversions"]
    expected = row["third_down_expected"]
    if team and tries is None and made is None:
        tries = made = 0
    if not _whole(tries) or not _whole(made) or made > tries:
        return issues + ["third_down_counts"]
    if not _equal(row["third_down_rate"], made / tries if tries else None):
        issues.append("third_down_rate")
    if expected is None:
        if row["third_down_over_expected"] is not None:
            issues.append("third_down_over_expected")
    elif not tries or type(expected) not in (int, float) or not 0 <= expected <= tries:
        issues.append("third_down_expected")
    elif not _equal(row["third_down_over_expected"], made - expected):
        issues.append("third_down_over_expected")
    return issues


def _volume(row: dict, team: dict | None) -> list[str]:
    issues = []
    caught = "receptions" if team is not None else "completions"
    for key in (*_ROLLUP, caught):
        if key in ("rz_targets", "so_targets") and team is None and row[key] is None:
            if _absent_zone(row, key[:2]):
                continue
        if not _whole(row[key]):
            issues.append(key)
    if issues:
        return issues
    if row[caught] > row["targets"] or row["touches"] != row["rushes"] + row[caught]:
        issues.append("touches")
    for zone in ("rz", "so"):
        if row[zone + "_touches"] > row["touches"] or (row[zone + "_targets"] or 0) > row["targets"]:
            issues.append(zone + "_volume")
    if team is None:
        return issues
    if not _whole(row["opportunities"]) or row["opportunities"] != row["rushes"] + row["targets"]:
        issues.append("opportunities")
    charted, yards = row["air_yards_targets"], row["air_yards"]
    if not _whole(charted) or charted > row["targets"]:
        issues.append("air_yards_targets")
    elif type(yards) not in (float, int) or not math.isfinite(yards) or (not charted and yards != 0):
        issues.append("air_yards")
    elif not _equal(row["adot"], yards / charted if charted else None):
        issues.append("adot")
    for key, share in _SHARES.items():
        total = team[key]
        if key == "rz_targets" and _absent_zone(team, "rz"):
            total = 0
        if not _whole(total) or not _whole(row["team_" + key]) or row["team_" + key] != total:
            issues.append("team_" + key)
        elif row[key] > total or not _equal(row[share], row[key] / total if total else None):
            issues.append(share)
    return issues


def _index(frame: pl.DataFrame, season: int, level: str) -> dict:
    if not frame.height or not frame.schema["season"].is_integer() or set(frame["season"]) != {season}:
        raise ValueError(f"{level}: empty or wrong season")
    rows = {}
    for row in frame.iter_rows(named=True):
        key = tuple(row[c] for c in _KEYS)
        if not all(_whole(v) and v for v in key):
            raise ValueError(f"{level}: invalid game or team ID {key}")
        if level == "player":
            player = row["player_id"]
            if player is None and isinstance(row.get("player_name"), str) and row["player_name"].strip():
                player = "name:" + row["player_name"].strip()
            elif not _whole(player) or not player:
                raise ValueError(f"{key}: missing or invalid player ID")
            key += (player,)
        elif level == "position_group":
            group = row["position_group"]
            if not isinstance(group, str) or not group.strip():
                raise ValueError(f"{key}: missing position group")
            key += (group.strip(),)
        if key in rows:
            raise ValueError(f"{level}: duplicate key {key}")
        rows[key] = row
    return rows


def audit(season: int, team: pl.DataFrame, player: pl.DataFrame, position_group: pl.DataFrame) -> dict:
    """Inspect full partitions. Unassigned opportunities can leave real gaps in team totals."""
    teams = _index(team, season, "team")
    players = _index(player, season, "player")
    groups = _index(position_group, season, "position_group")
    findings = []
    sides = Counter(k[0] for k in teams)
    for gid, n in sides.items():
        if n != 2:
            findings.append({"level": "team", "key": [gid], "issues": ["game_sides"], "sides": n})
    assigned: dict[tuple, Counter] = defaultdict(Counter)
    totals: dict[tuple, Counter] = defaultdict(Counter)
    for level, rows in (("team", teams), ("player", players), ("position_group", groups)):
        for key, row in rows.items():
            parent = teams.get(key[:2])
            if parent is None:
                findings.append({"level": level, "key": key, "issues": ["missing_team"]})
                continue
            errors = _rates(row, level == "team") + _volume(row, None if level == "team" else parent)
            if level == "player" and row["player_id"] is None:
                errors.append("unresolved_player_id")
            if not _whole(row["week"]) or row["week"] != parent["week"]:
                errors.append("week")
            if errors:
                findings.append({"level": level, "key": key, "issues": errors})
            if level == "player":
                counts = {field: row[field] for field in _ROLLUP if _whole(row[field])}
                totals[key[:2]].update(counts)
                group = row["position_group"]
                if row["player_id"] is not None and isinstance(group, str) and group.strip():
                    assigned[(*key[:2], group.strip())].update(counts)
    for key in sorted(groups.keys() | assigned.keys()):
        if key not in groups or key not in assigned:
            fields = ["missing_group" if key not in groups else "missing_players"]
        else:
            fields = [f for f in _ROLLUP if groups[key][f] != assigned[key][f]]
        if fields:
            findings.append({"level": "position_totals", "key": key, "issues": fields})
    for key, row in teams.items():
        gap = {k: row[k] - totals[key][k] for k in _ROLLUP if _whole(row[k]) and row[k] != totals[key][k]}
        if gap or key not in totals:
            kind = "overcount" if any(n < 0 for n in gap.values()) else "unassigned"
            findings.append({"level": "team_totals", "key": key, "issues": [kind], "team_minus_players": gap})
    return {"season": season, "games": len(sides), "players": len(players), "findings": findings}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("season", type=int)
    args = parser.parse_args()
    try:
        frames = {
            level: pl.read_parquet(args.directory / f"adv_{level}_usage_{args.season}.parquet")
            for level in ("team", "player", "position_group")
        }
        report = audit(args.season, **frames)
    except (OSError, KeyError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        parser.error(str(exc))
    print(json.dumps(report, allow_nan=False))
    return int(bool(report["findings"]))


if __name__ == "__main__":
    raise SystemExit(main())
