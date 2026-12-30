"""Audit captured NBA and WNBA tracking responses independently of file-presence flags.

Run with --root pointing to nba_stats or wnba_stats, --season the season ending
year and --out a new CSV path. Never schedules downloads or changes captures.

Exit 0 means every scheduled response passed the structural checks, 1 means
review individual rows, and 2 means invalid inputs or output. Check status,
schedule_complete and listed together. A noncanonical clock such as 5:60
needs review separate from empty responses. Preserve populated endpoints.
Use --require-opponents for full responses, not for sampled player lists.
The empty_candidate column identifies listed placeholders for manual review.
It never authorizes replacement.
A zero_tracking team has playing time but no measured movement, touches
or passes. Treat this as unavailable tracking evidence, even if the ordinary
box statistics are populated. A player sum larger than the team total is
actionable even in a sample. Smaller sums cannot establish completeness.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import re
import sys
from pathlib import Path
from typing import TypeGuard

import polars as pl

ENDPOINTS = {
    "boxscoredefensivev2": "boxScoreDefensive",
    "boxscorematchupsv3": "boxScoreMatchups",
    "boxscoreplayertrackv3": "boxScorePlayerTrack",
}


def _id(value: object) -> TypeGuard[int]:
    return type(value) is int and value > 0


def _object(pairs: list[tuple[str, object]]) -> dict:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate tracking field")
    return obj


def _finite(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("nonfinite tracking value")
    return number


def _clock(endpoint: str, row: dict) -> str:
    stats = row.get("statistics")
    if not isinstance(stats, dict):
        return ""
    key = "minutes" if endpoint == "boxscoreplayertrackv3" else "matchupMinutes"
    return stats[key] if isinstance(stats.get(key), str) else ""


_RATE_TOLERANCE = 0.000500000001  # Three decimal places plus floating point roundoff.
_SHOTS: dict[str, tuple[str, ...]] = {
    "matchupFieldGoals": ("matchupFieldGoalPercentage", "matchupFieldGoalsPercentage"),
    "matchupThreePointers": ("matchupThreePointerPercentage", "matchupThreePointersPercentage"),
    "matchupFreeThrows": (),
    "helpFieldGoals": ("helpFieldGoalsPercentage",),
    "contestedFieldGoals": ("contestedFieldGoalPercentage",),
    "uncontestedFieldGoals": ("uncontestedFieldGoalsPercentage",),
    "defendedAtRimFieldGoals": ("defendedAtRimFieldGoalPercentage",),
}
_SHOOTING_SPLITS = ("contestedFieldGoals", "uncontestedFieldGoals")
_CHANCES = ("reboundChancesOffensive", "reboundChancesDefensive", "reboundChancesTotal")
_ADDITIVE = ("assists", "passes", "touches", "secondaryAssists", "freeThrowAssists")
_COUNTS = (
    *_ADDITIVE,
    "playerPoints",
    "teamPoints",
    "matchupAssists",
    "matchupTurnovers",
    "matchupBlocks",
    "matchupPotentialAssists",
    "switchesOn",
    "helpBlocks",
    "shootingFouls",
    "blocks",
    "steals",
    "defensiveRebounds",
    *_CHANCES,
)


_TIME_RATES = ("percentageDefenderTotalTime", "percentageOffensiveTotalTime", "percentageTotalTimeBothOn")
_SHOT_ALIASES = {name: group + "Rate" for group, rates in _SHOTS.items() for name in rates}
_DETAIL_FIELDS = frozenset(
    (*_COUNTS, *_TIME_RATES, "matchupMinutesSort", "partialPossessions", *(prefix + "Made" for prefix in _SHOTS))
)


def _uneven_details(box: dict, endpoint: str) -> bool:
    """Compare both rosters, without requiring new fields of older feeds.

    _stat_issue already enforces made/attempted pairs and the rate checks.
    Normalize defensive-v2 and matchup-v3 shot percentage spellings.
    """
    signatures: set[frozenset[str]] = set()
    for side in ("homeTeam", "awayTeam"):
        for player in box[side]["players"]:
            rows = player["matchups"] if endpoint == "boxscorematchupsv3" else [player]
            for row in rows:
                signatures.add(
                    frozenset(
                        _SHOT_ALIASES.get(k, k) for k in row["statistics"] if k in _DETAIL_FIELDS or k in _SHOT_ALIASES
                    )
                )
                if len(signatures) > 1:
                    return True
    return False


def _stat_issue(stats: dict, clock: str) -> str:
    """Validate only supplied families. The schedule slices include just the clock."""
    for key in _COUNTS:
        if key in stats and (type(stats[key]) is not int or stats[key] < 0):
            return "invalid_count"
    for key in ("matchupMinutesSort", "partialPossessions", "speed", "distance"):
        if key in stats and (type(stats[key]) not in (int, float) or stats[key] < 0):
            return "invalid_measurement"
    if "matchupMinutesSort" in stats:
        # Raw time includes fractions, while the displayed clock rounds to seconds.
        if len(clock) > 9:
            return "clock_conflict"
        seconds = int(clock[:-3]) * 60 + int(clock[-2:])
        if not seconds - 0.5 <= stats["matchupMinutesSort"] <= seconds + 0.5:
            return "clock_conflict"
    for key in (*_TIME_RATES, "fieldGoalPercentage"):
        if key in stats and (type(stats[key]) not in (int, float) or not 0 <= stats[key] <= 1):
            return "invalid_rate"
    for group, rates in _SHOTS.items():
        made, attempted = group + "Made", group + "Attempted"
        if not any(key in stats for key in (made, attempted, *rates)):
            continue
        if made not in stats or attempted not in stats:
            return "partial"
        hits, shots = stats[made], stats[attempted]
        if type(hits) is not int or type(shots) is not int or not 0 <= hits <= shots:
            return "invalid_shots"
        for rate in rates:
            if rate in stats:
                value = stats[rate]
                # Both feeds publish ratios rounded to three decimal places.
                if (
                    type(value) not in (int, float)
                    or not 0 <= value <= 1
                    or abs(value - (hits / shots if shots else 0)) > _RATE_TOLERANCE
                ):
                    return "invalid_rate"
    if any(key in stats for key in _CHANCES):
        if not all(key in stats for key in _CHANCES):
            return "partial"
        # The feed is not additive. Denver reports 8 offensive, 15 defensive and 21 total.
        offense, defense, total = (stats[key] for key in _CHANCES)
        if not max(offense, defense) <= total <= offense + defense:
            return "invalid_rebound_chances"
    if any(group + "Made" in stats for group in _SHOOTING_SPLITS):
        if not all(group + "Made" in stats for group in _SHOOTING_SPLITS):
            return "partial"
        makes = sum(stats[group + "Made"] for group in _SHOOTING_SPLITS)
        attempts = sum(stats[group + "Attempted"] for group in _SHOOTING_SPLITS)
        # A zero-tracking feed can still carry the ordinary box FG%. No denominator, no rate check.
        if (
            attempts
            and "fieldGoalPercentage" in stats
            and abs(stats["fieldGoalPercentage"] - makes / attempts) > _RATE_TOLERANCE
        ):
            return "invalid_rate"
    for prefix, blocks in (("matchup", "matchupBlocks"), ("help", "helpBlocks")):
        shots = prefix + "FieldGoals"
        if blocks in stats and shots + "Made" in stats:
            if stats[blocks] > stats[shots + "Attempted"] - stats[shots + "Made"]:
                return "invalid_blocks"
    # Partial shooting evidence gives a lower bound, never an inferred zero.
    fg = stats.get("matchupFieldGoalsMade")
    threes = stats.get("matchupThreePointersMade")
    if fg is not None and threes is not None:
        twos_attempted = stats["matchupFieldGoalsAttempted"] - stats["matchupThreePointersAttempted"]
        if not 0 <= fg - threes <= twos_attempted:
            return "invalid_shots"
    points = stats.get("playerPoints")
    free = stats.get("matchupFreeThrowsMade")
    minimum = 2 * max(fg or 0, threes or 0) + (threes or 0) + (free or 0)
    if points is not None and (
        points < minimum or (fg is not None and threes is not None and free is not None and points != minimum)
    ):
        return "scoring_conflict"
    # A player's own points cannot also carry their assists.
    if "teamPoints" in stats and stats["teamPoints"] < max(points or 0, minimum) + 2 * stats.get("matchupAssists", 0):
        return "scoring_conflict"
    return ""


def _sample_issue(team: dict, clock: str) -> str:
    """Lower bounds from the listed players, never an assertion that the roster is complete."""
    lines = [p["statistics"] for p in team["players"]]
    totals = team["statistics"]
    for group in _SHOOTING_SPLITS:
        # Defender credits can overlap, so count only shots taken. Missing a whole
        # family on one line is different from an explicitly reported 0-for-0.
        made, attempted = group + "Made", group + "Attempted"
        present = [line for line in lines if made in line]
        if made not in totals and not present:
            continue
        if made not in totals or len(present) != len(lines):
            return "partial"
        hits = sum(line[made] for line in lines)
        misses = sum(line[attempted] - line[made] for line in lines)
        if hits > totals[made] or misses > totals[attempted] - totals[made]:
            return "above_team_total"

    if "distance" in totals or any("distance" in line or "speed" in line for line in lines):
        if "distance" not in totals or not all("distance" in line and "speed" in line for line in lines):
            return "partial"
        # Distances display hundredths of a mile. Sum conservative lower bounds,
        # allowing for each recorded player's rounding and team rounding separately.
        measurements = [totals["distance"], *(line["distance"] for line in lines)]
        if any(d > sys.float_info.max / (200 * len(measurements)) for d in measurements):
            return "invalid_measurement"
        distance = sum(max(0, d * 200 - 1) for d in measurements[1:])
        if distance > measurements[0] * 200 + 1 + 1e-9:
            return "above_team_total"

    # Aggregate minutes count five players at once. Allow for rounding each clock to a second.
    clocks = [clock, *(line["minutes"] for line in lines)]
    if any(len(value) > 9 for value in clocks):
        return "clock_conflict"
    total, *played = [60 * int(value[:-3]) + int(value[-2:]) for value in clocks]
    # Each displayed value may be half a second above or below the underlying time.
    if any(seconds - 0.5 > (total + 0.5) / 5 for seconds in played) or sum(played) - len(played) / 2 > total + 0.5:
        return "clock_conflict"
    return ""


def _team_issue(team: dict) -> str:
    """Players may be sampled. Compare lower bounds only on additive measures."""
    if "statistics" not in team:
        # Legacy clock-only captures omit the team aggregate entirely.
        if any(p["statistics"].keys() - {"minutes"} for p in team["players"]):
            return "partial"
        return ""
    totals = team["statistics"]
    clock = _clock("boxscoreplayertrackv3", team)
    if not clock.strip():
        return "partial"
    if not re.fullmatch(r"[0-9]+:[0-5][0-9]", clock):
        return "noncanonical_clock"
    if issue := _stat_issue(totals, clock):
        return issue
    for key in _ADDITIVE:
        observed = [p["statistics"][key] for p in team["players"] if key in p["statistics"]]
        if key in totals and sum(observed) > totals[key]:
            return "above_team_total"
        if (observed or key in totals) and (key not in totals or len(observed) != len(team["players"])):
            return "partial"
    if issue := _sample_issue(team, clock):
        return issue
    channels = ("distance", "touches", "passes")
    if any(key in totals for key in channels):
        if not all(key in totals for key in channels):
            return "partial"
        if clock.strip("0:") and all(totals[key] == 0 for key in channels):
            return "zero_tracking"
    return ""


def _player_details(endpoint: str, player: dict, other: int, opponents: set[int]) -> str:
    """Check nested assignments before comparing them against the opposite roster."""
    matchups = endpoint == "boxscorematchupsv3"
    values = player.get("matchups") if matchups else [player]
    if not isinstance(values, list) or not values:
        return "partial"
    targets: set[int] = set()
    status = "present"
    for value in values:
        if not isinstance(value, dict) or not _id(value.get("personId")):
            return "partial"
        if matchups:
            if "teamId" in value and (not _id(value["teamId"]) or value["teamId"] != other):
                return "wrong_opponent"
            target = value["personId"]
            if target in targets:
                return "duplicate_matchup"
            targets.add(target)
        clock = _clock(endpoint, value)
        if not clock.strip():
            return "partial"
        if not re.fullmatch(r"[0-9]+:[0-5][0-9]", clock):
            status = "noncanonical_clock"
        elif issue := _stat_issue(value["statistics"], clock):
            return issue
        elif matchups and ("teamPoints" in value["statistics"]) != ("playerPoints" in value["statistics"]):
            return "partial"
    opponents.update(targets)
    return status


def _duration_issue(box: dict) -> str:
    """The same game has one elapsed duration even when player samples differ."""
    home, away = (_clock("boxscoreplayertrackv3", box[key]) for key in ("homeTeam", "awayTeam"))
    if bool(home) != bool(away):
        return "partial"
    if home and away:
        # Clocks already passed the individual format and length checks.
        seconds = [60 * int(t[:-3]) + int(t[-2:]) for t in (home, away)]
        if min(seconds) == 0 or abs(seconds[0] - seconds[1]) > 1:
            return "clock_conflict"
    return ""


def classify(
    raw: bytes, endpoint: str, game: str, home: int | None, away: int | None, *, require_opponents: bool = False
) -> str:
    """Keep empty responses distinct from malformed, mismatched or partial data."""
    try:
        doc = json.loads(raw, object_pairs_hook=_object, parse_float=_finite, parse_constant=_finite)
    except (ValueError, RecursionError):
        return "malformed"
    if not isinstance(doc, dict) or not isinstance(box := doc.get(ENDPOINTS[endpoint]), dict):
        return "malformed"
    actual_home, actual_away = box.get("homeTeamId"), box.get("awayTeamId")
    if box.get("gameId") != game:
        return "wrong_game"
    if not _id(actual_home) or not _id(actual_away) or actual_home == actual_away:
        return "wrong_team"
    for expected, observed in ((home, actual_home), (away, actual_away)):
        if expected is not None and (not _id(expected) or observed != expected):
            return "schedule_conflict"
    home, away = actual_home, actual_away
    invalid_clock = False
    zero_tracking = False
    active = 0
    rosters: dict[int, set[int]] = {home: set(), away: set()}
    opponents: dict[int, set[int]] = {home: set(), away: set()}
    for side, team, other in (("homeTeam", home, away), ("awayTeam", away, home)):
        content = box.get(side)
        if side not in box:
            return "malformed"
        if content is None:
            continue
        if not isinstance(content, dict):
            return "malformed"
        if "players" not in content:
            return "malformed"
        players = content.get("players")
        nested_id = content.get("teamId")
        if players is None or players == []:
            # The feed uses zero for an empty side. A conflicting real ID
            # is a source mix-up even if there are no player rows.
            if nested_id is not None and (type(nested_id) is not int or nested_id not in (0, team)):
                return "wrong_team"
            if nested_id == team or content.get("statistics") not in (None, {}):
                return "partial"
            continue
        if not isinstance(players, list):
            return "malformed"
        if not _id(nested_id) or nested_id != team:
            return "wrong_team"
        active += 1
        for player in players:
            if not isinstance(player, dict) or not _id(player.get("personId")):
                return "invalid_player"
            pid = player["personId"]
            if pid in rosters[home] or pid in rosters[away]:
                return "invalid_player"
            if "teamId" in player and (not _id(player["teamId"]) or player["teamId"] != team):
                return "wrong_team"
            rosters[team].add(pid)
            status = _player_details(endpoint, player, other, opponents[team])
            if status == "noncanonical_clock":
                invalid_clock = True
            elif status != "present":
                return status
        if endpoint == "boxscoreplayertrackv3" and not invalid_clock:
            issue = _team_issue(content)
            if issue == "zero_tracking":
                zero_tracking = True
            elif issue:
                return issue
    for team, other in ((home, away), (away, home)):
        if opponents[team] & rosters[team]:
            return "wrong_opponent"
        if active == 2 and require_opponents and not opponents[team] <= rosters[other]:
            return "unlisted_opponent"
    if active == 2 and invalid_clock:
        return "noncanonical_clock"
    if active == 2 and endpoint in ("boxscoredefensivev2", "boxscorematchupsv3") and _uneven_details(box, endpoint):
        return "partial"
    if active == 2 and endpoint == "boxscoreplayertrackv3":
        if duration := _duration_issue(box):
            return duration
    if active == 2 and zero_tracking:
        return "zero_tracking"
    return ("empty", "partial", "present")[active]


def inspect(root: Path, league: str, season: int, *, require_opponents: bool = False) -> list[dict]:
    """Audit the full supplied schedule. One result per game and endpoint."""
    if league not in ("nba", "wnba") or not 1997 <= season <= 2100:
        raise ValueError("invalid league or season")
    label = str(season) if league == "wnba" else f"{season - 1}-{season % 100:02d}"
    # Digits 4-5 encode the start year even in an NBA ending-year directory.
    prefix = "10" if league == "wnba" else "00"
    start_year = season if league == "wnba" else season - 1
    schedule = pl.read_parquet(root / f"{league}_stats_schedule_master.parquet").filter(
        pl.col("season").cast(pl.String) == label
    )
    if schedule.is_empty() or schedule["game_id"].n_unique() != schedule.height:
        raise ValueError("empty or ambiguous schedule")
    results = []
    for row in schedule.sort("game_id").iter_rows(named=True):
        gid = row["game_id"]
        home, away = row["home_team_id"], row["away_team_id"]
        if (
            not isinstance(gid, str)
            or not re.fullmatch(rf"{prefix}[0-9]{start_year % 100:02d}[0-9]{{5}}", gid)
            or gid == "0000000000"
            or (home is not None and not _id(home))
            or (away is not None and not _id(away))
            or (home is not None and home == away)
        ):
            raise ValueError("invalid schedule game or matchup")
        if row["season_type"] not in ("regular_season", "playoffs", "preseason", "playin", "play_in", "all_star"):
            raise ValueError("unrecognized season type")
        complete = home is not None and away is not None
        for endpoint in ENDPOINTS:
            listed = row.get("has_" + endpoint)
            if not isinstance(listed, (bool, type(None))):
                raise ValueError("invalid schedule endpoint flag")
            path = root / "json" / endpoint / str(season) / (gid + ".json")
            try:
                raw = path.read_bytes()
            except FileNotFoundError:
                status, digest = "missing", ""
            except OSError:
                status, digest = "unreadable", ""
            else:
                status = classify(raw, endpoint, gid, home, away, require_opponents=require_opponents)
                digest = hashlib.sha256(raw).hexdigest()
            results.append(
                dict(
                    league=league,
                    season=season,
                    season_type=row["season_type"],
                    game_id=gid,
                    home=home,
                    away=away,
                    endpoint=endpoint,
                    listed=listed,
                    status=status,
                    schedule_complete=complete,
                    sha256=digest,
                    empty_candidate=status == "empty" and complete and listed is True,
                )
            )
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--league", required=True, choices=("nba", "wnba"))
    parser.add_argument("--season", required=True, type=int)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--require-opponents", action="store_true", help="Check matchups against full opposing lists")
    args = parser.parse_args(argv)
    try:
        if args.out.suffix.lower() != ".csv":
            raise ValueError("use a new .csv output")
        rows = inspect(args.root, args.league, args.season, require_opponents=args.require_opponents)
        with args.out.open("x", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0])
            writer.writeheader()
            writer.writerows(rows)
    except (KeyError, OSError, ValueError, pl.exceptions.PolarsError) as exc:
        print(f"Invalid tracking inputs: {exc}", file=sys.stderr)
        return 2
    review = [r for r in rows if r["status"] != "present" or not r["schedule_complete"] or r["listed"] is not True]
    print(
        json.dumps(
            {
                "games": len(rows) // len(ENDPOINTS),
                "review": len(review),
                "affected_games": len({r["game_id"] for r in review}),
            }
        )
    )
    return 1 if review else 0


if __name__ == "__main__":
    raise SystemExit(main())
