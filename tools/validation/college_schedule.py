"""Explain NCAA college basketball coverage gaps without creating or excusing a game link."""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from pathlib import Path

import polars as pl

from tools.validation.raw_repo import RawRepo, id_text


def _id(value: object) -> str:
    key = id_text(value)
    if not key or not key.isascii() or not key.isdecimal() or key.startswith("0"):
        raise ValueError("invalid school id")
    return key


def _pairs(frame: pl.DataFrame, column: str) -> dict[str, str]:
    """Require a one-to-one mapping within this season before interpreting an absent school."""
    result: dict[str, str] = {}
    reverse: dict[str, str] = {}
    for espn, ncaa in frame.select("espn_team_id", column).iter_rows():
        key, value = _id(espn), _id(ncaa)
        if result.setdefault(key, value) != value or reverse.setdefault(value, key) != key:
            raise ValueError("conflicting school ids")
    return result


def _cancellations(schedule: pl.DataFrame) -> set[tuple[str, str, dt.date]]:
    """A cancellation needs both team rows, no contest ID or scores, and no contradictory game."""
    rows: dict[tuple[str, str, dt.date], list[bool]] = defaultdict(list)
    fields = ["team_id", "opponent_id", "game_date", "detail", "contest_id", "home_score", "away_score"]
    for team, opponent, date, detail, contest, home, away in schedule.select(fields).iter_rows():
        if opponent is None:
            continue
        day = dt.datetime.strptime(str(date).split(" ", 1)[0], "%m/%d/%Y").date()
        canceled = detail in ("Canceled", "Cancelled") and contest is None and home is None and away is None
        rows[(_id(team), _id(opponent), day)].append(canceled)
    return {(a, b, day) for (a, b, day), flags in rows.items() if flags == [True] and rows.get((b, a, day)) == [True]}


def _evidence(league: str, season: int, lost: pl.DataFrame, teams: pl.DataFrame, schedule: pl.DataFrame) -> dict:
    for frame in (teams, schedule):
        if set(frame["season"].cast(pl.String)) != {str(season)} or set(frame["league"]) != {league}:
            raise ValueError("wrong or missing season evidence")
    csv = Path(__file__).parents[2] / "sportsdataverse" / league / "data" / f"ncaa_espn_team_crosswalk_{league}.csv"
    schools = pl.read_csv(csv, infer_schema=False).filter(pl.col("season") == f"{season - 1}-{season % 100:02}")
    expected = _pairs(schools, "ncaa_team_id")
    if schools.is_empty():
        raise ValueError("no bundled season crosswalk")
    listed = _pairs(teams, "ncaa_team_id")
    scheduled = _pairs(schedule, "team_id")
    present = set(listed.values()) | set(scheduled.values())
    canceled = _cancellations(schedule)
    missing: dict[str, list[str]] = defaultdict(list)
    conflicts, unknown, cancellations, bad_games = set(), set(), [], []
    for game, date, home, away in lost.select("espn_game_id", "date", "home_id", "away_id").iter_rows():
        try:
            a, b = _id(home), _id(away)
        except ValueError:
            bad_games.append(game)
            continue
        if a == b:
            bad_games.append(game)
            continue
        for team in (a, b):
            if team not in expected:
                unknown.add(team)
            elif team not in listed and team not in scheduled and expected[team] not in present:
                missing[team].append(game)
            elif listed.get(team) != expected[team] or scheduled.get(team) != expected[team]:
                conflicts.add(team)
        if (expected.get(a), expected.get(b), date) in canceled and not {a, b} & conflicts:
            cancellations.append(game)
    return {
        "missing_schools": [
            {"espn": team, "ncaa": expected[team], "games": sorted(games)} for team, games in sorted(missing.items())
        ],
        "affected_games": len({game for games in missing.values() for game in games}),
        "inconsistent_schools": sorted(conflicts),
        "outside_crosswalk": sorted(unknown),
        "invalid_matchups": sorted(bad_games),
        "canceled_by_both": sorted(cancellations),
    }


def school_scope(repo: RawRepo, league: str, season: int, lost: pl.DataFrame) -> dict:
    """Identify holes in the NCAA season inputs, retaining every missed ESPN final in the finding."""
    if league not in ("mbb", "wbb"):
        return {}
    if not {"home_id", "away_id"} <= set(lost.columns):
        return {"school_evidence": "no matchup ids"}
    paths = [f"{league}/{family}/parquet/{season}.parquet" for family in ("teams", "schedules")]
    try:
        repo.materialize(paths)
        teams, schedule = (pl.read_parquet(repo.root / path) for path in paths)
        return {"school_evidence": _evidence(league, season, lost, teams, schedule)}
    except (
        OSError,
        RuntimeError,
        ValueError,
        TypeError,
        pl.exceptions.PolarsError,
        pl.exceptions.PanicException,
    ) as exc:
        # These optional inputs must never erase the primary missing-game alert.
        return {"school_evidence": f"unavailable ({type(exc).__name__})"}
