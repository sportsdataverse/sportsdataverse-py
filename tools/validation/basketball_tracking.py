"""Audit captured NBA and WNBA tracking responses independently of file-presence flags.

Run with --root pointing to nba_stats or wnba_stats, --season the season ending
year and --out a new CSV path. Never schedules downloads or changes captures.

Exit 0 means every scheduled response passed the structural checks, 1 means
review individual rows, and 2 means invalid inputs or output. Check status,
schedule_complete and listed together. A noncanonical clock such as 5:60
needs review separate from empty responses. Preserve populated endpoints.
This check cannot establish whether every athlete or statistic was returned.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from pathlib import Path

import polars as pl

ENDPOINTS = {
    "boxscoredefensivev2": "boxScoreDefensive",
    "boxscorematchupsv3": "boxScoreMatchups",
    "boxscoreplayertrackv3": "boxScorePlayerTrack",
}


def _id(value: object) -> bool:
    return type(value) is int and value > 0


def _clock(endpoint: str, row: dict) -> str:
    stats = row.get("statistics")
    if not isinstance(stats, dict):
        return ""
    key = "minutes" if endpoint == "boxscoreplayertrackv3" else "matchupMinutes"
    return stats[key] if isinstance(stats.get(key), str) else ""


def classify(raw: bytes, endpoint: str, game: str, home: int | None, away: int | None) -> str:
    """Keep empty responses distinct from malformed, mismatched or partial data."""
    try:
        doc = json.loads(raw)
    except (ValueError, RecursionError):
        return "malformed"
    if not isinstance(doc, dict) or not isinstance(box := doc.get(ENDPOINTS[endpoint]), dict):
        return "malformed"
    actual_home, actual_away = box.get("homeTeamId"), box.get("awayTeamId")
    if box.get("gameId") != game:
        return "wrong_game"
    if not _id(actual_home) or not _id(actual_away) or actual_home == actual_away:
        return "wrong_team"
    if (home is not None and actual_home != home) or (away is not None and actual_away != away):
        return "schedule_conflict"
    home, away = actual_home, actual_away
    invalid_clock = False
    active = 0
    seen: set[int] = set()
    for side, team in (("homeTeam", home), ("awayTeam", away)):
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
            continue
        if not isinstance(players, list):
            return "malformed"
        if not _id(nested_id) or nested_id != team:
            return "wrong_team"
        active += 1
        for player in players:
            if not isinstance(player, dict) or not _id(player.get("personId")) or player["personId"] in seen:
                return "invalid_player"
            seen.add(player["personId"])
            values = player.get("matchups") if endpoint == "boxscorematchupsv3" else [player]
            if not isinstance(values, list) or not values:
                return "partial"
            for value in values:
                if not isinstance(value, dict) or not _id(value.get("personId")):
                    return "partial"
                clock = _clock(endpoint, value)
                if not clock.strip():
                    return "partial"
                if not re.fullmatch(r"[0-9]+:[0-5][0-9]", clock):
                    invalid_clock = True
    if active == 2 and invalid_clock:
        return "noncanonical_clock"
    return ("empty", "partial", "present")[active]


def inspect(root: Path, league: str, season: int) -> list[dict]:
    """Audit the full supplied schedule. One result per game and endpoint."""
    if league not in ("nba", "wnba") or not 1997 <= season <= 2100:
        raise ValueError("invalid league or season")
    label = str(season) if league == "wnba" else f"{season - 1}-{season % 100:02d}"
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
            or not re.fullmatch(r"[0-9]{10}", gid)
            or (home is not None and not _id(home))
            or (away is not None and not _id(away))
            or (home is not None and home == away)
        ):
            raise ValueError("invalid schedule game or matchup")
        if row["season_type"] not in ("regular_season", "playoffs", "preseason", "playin", "play_in", "all_star"):
            raise ValueError("unrecognized season type")
        for endpoint in ENDPOINTS:
            if not isinstance(row.get("has_" + endpoint), (bool, type(None))):
                raise ValueError("invalid schedule endpoint flag")
            path = root / "json" / endpoint / str(season) / (gid + ".json")
            try:
                raw = path.read_bytes()
            except FileNotFoundError:
                status, digest = "missing", ""
            except OSError:
                status, digest = "unreadable", ""
            else:
                status = classify(raw, endpoint, gid, home, away)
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
                    listed=row.get("has_" + endpoint),
                    status=status,
                    schedule_complete=home is not None and away is not None,
                    sha256=digest,
                )
            )
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--league", required=True, choices=("nba", "wnba"))
    parser.add_argument("--season", required=True, type=int)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        if args.out.suffix.lower() != ".csv":
            raise ValueError("use a new .csv output")
        rows = inspect(args.root, args.league, args.season)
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
