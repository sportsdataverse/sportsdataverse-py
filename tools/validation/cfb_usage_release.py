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
_ROLLUP = (
    "rushes",
    "targets",
    "touches",
    "first_downs",
    "rz_touches",
    "rz_targets",
    "rz_rushes",
    "so_touches",
    "so_targets",
    "so_rushes",
)
_TEAM_COUNTS = (
    *_ROLLUP,
    "touchdowns",
    "rz_touchdowns",
    "so_touchdowns",
    "third_down_opportunities",
    "third_down_conversions",
)
_KEYS = ("game_id", "pos_team_id")
_POSITION_COUNTS = (
    *_TEAM_COUNTS,
    "receptions",
    "opportunities",
    "fd_or_td",
    "explosive_plays",
    "successful_plays",
    "air_yards_targets",
)
_POSITION_VALUES = ("rush_yards", "receiving_yards", "air_yards", "epa", "rush_epa", "target_epa")


def _whole(value: object) -> bool:
    return type(value) is int and value >= 0


def _equal(value: object, expected: float | None) -> bool:
    if expected is None:
        return value is None
    return type(value) in (int, float) and math.isclose(float(value), expected, rel_tol=1e-9, abs_tol=1e-10)


def _absent_zone(row: dict, zone: str) -> bool:
    """Only the touches column is zero-filled after a missing zone join."""
    fields = ("plays", "trips", "targets", "rushes", "touchdowns", "touchdown_rate", "points", "successes", "epa")
    derived = ("points_per_trip", "success_rate", "epa_per_play")
    touches = row[zone + "_touches"]
    return _whole(touches) and touches == 0 and all(row[zone + "_" + key] is None for key in fields + derived)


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
            for metric, rate_key, divisor in (
                ("successes", "success_rate", plays),
                ("epa", "epa_per_play", plays),
                ("points", "points_per_trip", denominator),
            ):
                value = row[zone + "_" + metric]
                if not _finite(value) or (
                    metric == "successes" and (not _whole(value) or (_whole(plays) and value > plays))
                ):
                    issues.append(zone + "_" + metric)
                elif _whole(divisor) and not _equal(row[zone + "_" + rate_key], value / divisor if divisor else None):
                    issues.append(zone + "_" + rate_key)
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


def _volume(row: dict, team: dict | None, *, orphan: bool = False) -> list[str]:
    issues = []
    offense = team is None and not orphan
    caught = "completions" if offense else "receptions"
    for key in (*_ROLLUP, caught):
        if key.startswith(("rz_", "so_")) and offense and row[key] is None:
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
    if offense:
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
    if team is None:
        return issues
    for key, share in _SHARES.items():
        total = team[key]
        if key == "rz_targets" and _absent_zone(team, "rz"):
            total = 0
        if not _whole(total) or not _whole(row["team_" + key]) or row["team_" + key] != total:
            issues.append("team_" + key)
        elif row[key] > total or not _equal(row[share], row[key] / total if total else None):
            issues.append(share)
    return issues


def _finite(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(float(value))


def _efficiency(row: dict, team: bool) -> list[str]:
    """The offense includes standing plays that never produce a rush or target."""
    base = "plays" if team else "opportunities"
    n = row[base]
    if not _whole(n) or not n:
        return [base]
    issues = []
    counts = ("first_downs", "touchdowns", "explosive_plays", "successful_plays")
    for key in counts:
        if not _whole(row[key]) or row[key] > n:
            issues.append(key)
    for key in ("third_down_opportunities", "rushes", "targets"):
        if _whole(row[key]) and row[key] > n:
            issues.append(key)
    rates = {"success_rate": "successful_plays", "explosive_rate": "explosive_plays"}
    if not team:
        rates["fd_td_rate"] = "fd_or_td"
        fd, td, either = row["first_downs"], row["touchdowns"], row["fd_or_td"]
        if not _whole(either) or not (_whole(fd) and _whole(td) and max(fd, td) <= either <= min(n, fd + td)):
            issues.append("fd_or_td")
    for rate, key in rates.items():
        if _whole(row[key]) and not _equal(row[rate], row[key] / n):
            issues.append(rate)
    values = ("epa",) if team else _POSITION_VALUES
    for key in values:
        if not _finite(row[key]):
            issues.append(key)
    epa_rate = "epa_per_play" if team else "epa_per_opportunity"
    if _finite(row["epa"]) and not _equal(row[epa_rate], row["epa"] / n):
        issues.append(epa_rate)
    if not team:
        for count, metric in (
            ("rushes", "rush_yards"),
            ("receptions", "receiving_yards"),
            ("rushes", "rush_epa"),
            ("targets", "target_epa"),
        ):
            if _whole(row[count]) and not row[count] and _finite(row[metric]) and row[metric] != 0:
                issues.append(metric + "_without_" + count)
        for role, field in (("rush", "rushes"), ("target", "targets")):
            value, count = row[role + "_epa"], row[field]
            if (
                _whole(count)
                and _finite(value)
                and not _equal(row["epa_per_" + role], value / count if count else None)
            ):
                issues.append("epa_per_" + role)
    if not team and _finite(row["rush_epa"]) and _finite(row["target_epa"]):
        if not _equal(row["epa"], row["rush_epa"] + row["target_epa"]):
            issues.append("epa_split")
    return issues


def _zone_plays(row: dict) -> list[str]:
    """Successes and failures must each fit inside the enclosing set of plays."""
    issues = []
    outer, wins = row["plays"], row["successful_plays"]
    for zone in ("so", "rz"):
        if _absent_zone(row, zone):
            outer = wins = 0
            continue
        plays, successes = row[zone + "_plays"], row[zone + "_successes"]
        trips = row[zone + "_trips"]
        if _whole(plays):
            if _whole(trips) and trips > plays:
                issues.append(zone + "_trips")
            if _whole(outer) and plays > outer:
                issues.append(zone + "_plays")
            elif all(_whole(value) for value in (outer, wins, successes)) and (
                successes > wins or plays - successes > outer - wins
            ):
                issues.append(zone + "_success_balance")
        outer, wins = plays, successes
    return issues


def _zone_volume(row: dict, team: bool) -> list[str]:
    """Red-zone plays occur inside the scoring opportunity. A missing team join means no plays."""
    issues = []
    fields = ("rushes", "targets", "touches", "touchdowns")
    prior = {field: row[field] for field in fields}
    for zone in ("so", "rz"):
        if team and _absent_zone(row, zone):
            prior = dict.fromkeys(fields, 0)
            continue
        volume = {field: row[zone + "_" + field] for field in fields}
        for field, value in volume.items():
            bound = prior[field]
            if not _whole(value) or (_whole(bound) and value > bound):
                issues.append(zone + "_" + field)
        rushes, touches, targets = (volume[field] for field in ("rushes", "touches", "targets"))
        caught = row["completions" if team else "receptions"]
        if all(_whole(n) for n in (rushes, touches, targets, caught)) and not (
            rushes <= touches <= rushes + min(targets, caught)
        ):
            issues.append(zone + "_touch_balance")
        if all(_whole(n) for n in (rushes, touches, targets)):
            outer = (prior["rushes"], prior["touches"], prior["targets"])
            if all(_whole(n) for n in outer):
                receptions = touches - rushes
                outer_receptions = outer[1] - outer[0]
                if receptions > outer_receptions or targets - receptions > outer[2] - outer_receptions:
                    issues.append(zone + "_reception_balance")
        prior = volume
    return issues


def _team_credit(row: dict) -> bool:
    """ESPN books a play nobody owns (a snap over the punter) to an athlete named "TEAM" or "- Team" with a negative ID."""
    return (
        type(row["player_id"]) is int
        and row["player_id"] < 0
        and str(row.get("player_name")).strip("- ").upper() == "TEAM"
    )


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
            elif not _team_credit(row) and (not _whole(player) or not player):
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
    weeks: dict[int, set[int]] = defaultdict(set)
    for (gid, _), team_row in teams.items():
        if _whole(team_row["week"]):
            weeks[gid].add(team_row["week"])
    for gid, n in sides.items():
        if len(weeks[gid]) > 1:
            findings.append({"level": "team", "key": [gid], "issues": ["week_conflict"]})
        if n != 2:
            findings.append({"level": "team", "key": [gid], "issues": ["game_sides"], "sides": n})
    owners = Counter((k[0], k[2]) for k in players if isinstance(k[2], int))
    assigned: dict[tuple, Counter] = defaultdict(Counter)
    incomplete_expected: set[tuple] = set()
    totals: dict[tuple, Counter] = defaultdict(Counter)
    for level, rows in (("team", teams), ("player", players), ("position_group", groups)):
        for key, row in rows.items():
            parent = teams.get(key[:2])
            errors = ["missing_team"] if parent is None else []
            errors += _rates(row, level == "team") + _volume(
                row, None if level == "team" else parent, orphan=parent is None
            )
            if level == "team":
                errors += _zone_plays(row)
            errors += _zone_volume(row, level == "team") + _efficiency(row, level == "team")
            label = row["pos_team"]
            if not isinstance(label, str) or not label.strip() or (parent is not None and label != parent["pos_team"]):
                errors.append("pos_team")
            if level == "player":
                if row["player_id"] is None:
                    errors.append("unresolved_player_id")
                elif _team_credit(row):
                    errors.append("team_credit")
                elif owners[key[0], key[2]] > 1:
                    errors.append("player_on_both_sides")
                if not isinstance(row["position_group"], str) or not row["position_group"].strip():
                    errors.append("missing_position_group")
            if not _whole(row["week"]) or (parent is not None and row["week"] != parent["week"]):
                errors.append("week")
            if errors:
                findings.append({"level": level, "key": key, "issues": list(dict.fromkeys(errors))})
            if level == "player":
                counts = {field: row[field] for field in _TEAM_COUNTS if _whole(row[field])}
                if _whole(row["receptions"]):
                    counts["completions"] = row["receptions"]
                totals[key[:2]].update(counts)
                group = row["position_group"]
                if row["player_id"] is not None and isinstance(group, str) and group.strip():
                    group_key = (*key[:2], group.strip())
                    parts = assigned[group_key]
                    if _finite(row["third_down_expected"]):
                        parts["third_down_expected"] += row["third_down_expected"]
                    elif row["third_down_opportunities"] != 0:
                        incomplete_expected.add(group_key)
                    parts.update({field: row[field] for field in _POSITION_COUNTS if _whole(row[field])})
                    parts.update({field: row[field] for field in _POSITION_VALUES if _finite(row[field])})
    for key in sorted(groups.keys() | assigned.keys()):
        if key not in groups or key not in assigned:
            fields = ["missing_group" if key not in groups else "missing_players"]
        else:
            fields = [f for f in _POSITION_COUNTS if groups[key][f] != assigned[key][f]]
            fields.extend(f for f in _POSITION_VALUES if not _equal(groups[key][f], assigned[key][f]))
            metric = "third_down_expected"
            if key in incomplete_expected:
                if metric in assigned[key] or groups[key][metric] is not None:
                    fields.append("incomplete_third_down_expected")
            elif not _equal(groups[key][metric], assigned[key].get(metric)):
                fields.append(metric)
        if fields:
            findings.append({"level": "position_totals", "key": key, "issues": fields})
    for key, row in teams.items():
        counts = totals.get(key, Counter())
        gap = {}
        for field in (*_TEAM_COUNTS, "completions"):
            total = row[field]
            if (
                field.startswith("third_down_")
                and row["third_down_opportunities"] is None
                and row["third_down_conversions"] is None
            ):
                total = 0
            if total is None and field.startswith(("rz_", "so_")) and _absent_zone(row, field[:2]):
                total = 0
            if _whole(total) and total != counts[field]:
                gap[field] = total - counts[field]
        if gap or key not in totals:
            kind = "overcount" if any(n < 0 for n in gap.values()) else "unassigned"
            findings.append({"level": "team_totals", "key": key, "issues": [kind], "team_minus_players": gap})
    return {
        "season": season,
        "games": len(sides),
        "players": len(players),
        "affected_game_ids": sorted({item["key"][0] for item in findings}),
        "findings": findings,
    }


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
