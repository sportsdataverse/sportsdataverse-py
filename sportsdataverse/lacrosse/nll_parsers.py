"""Parsers for the National Lacrosse League's stats feed (``nll_*``)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, LOCAL, STR, UTC, at, nodes, request_of, table, without
from sportsdataverse.lacrosse.nll_runtime import SEASON_OFFSET

__all__ = [
    "parse_nll_match",
    "parse_nll_match_goals",
    "parse_nll_match_penalties",
    "parse_nll_match_player_stats",
    "parse_nll_match_team_stats",
    "parse_nll_players",
    "parse_nll_schedule",
    "parse_nll_standings",
    "parse_nll_teams",
]

_SIDES = ("home", "away")


def _local_start(row: dict[str, Any]) -> str | None:
    """The venue's own start time; seasons before the league's current system have only the UTC instant."""
    day, clock = at(row, "date.startDate"), at(row, "date.startTime")
    return f"{day}T{clock}" if day and clock else None


def _side(side: str, prefix: str = "") -> dict[str, Any]:
    return {
        f"{side}_team_id": (f"{prefix}{side}.id", INT),
        f"{side}_team": (f"{prefix}{side}.displayName", STR),
        f"{side}_code": (f"{prefix}{side}.code", STR),
        f"{side}_score": (f"{prefix}{side}.score.score", INT),
    }


_WHEN = {
    "start_time": ("date.utcMatchStart", UTC),
    "start_time_local": (_local_start, LOCAL),
    "venue_id": ("venue.id", INT),
    "venue": ("venue.name", STR),
    "time_zone": ("venue.timeZone", STR),
}
_STATUS = {
    "status": ("status.name", STR),
    "period": ("status.period", INT),
    "winner_id": ("winningSquadId", INT),
}

SCHEDULE = {
    "season": ("_season", INT),
    "phase": ("_phase", STR),
    "week": ("_week.number", INT),
    "week_name": ("_week.name", STR),
    "match_id": ("id", INT),
    "match_type": ("type.name", STR),
    **_WHEN,
    **_side("home", "squads."),
    **_side("away", "squads."),
    **_STATUS,
}

STANDINGS = {
    "season": ("_season", INT),
    "position": INT,
    "team_id": INT,
    "team": (lambda r: " ".join(filter(None, (r.get("city"), r.get("nickname")))), STR),
    "clinch": ("clinch_text", STR),
    "games_played": INT,
    "wins": INT,
    "losses": INT,
    "win_percentage": FLOAT,
    "goals_for": INT,
    "goals_against": INT,
    "goal_difference": ("goal_diff", INT),
}

TEAMS = {
    "season": ("_season", INT),
    "team_id": ("id", INT),
    "team": ("displayName", STR),
    "city": ("team_city", STR),
    "nickname": STR,
    "code": STR,
    "first_season": INT,
    "website": ("team_website_url", STR),
    "logo": ("team_logo.url", STR),
}

PLAYERS = {
    "season": ("_season", INT),
    "player_id": ("personId", INT),
    "player": ("fullname", STR),
    "first_name": ("firstname", STR),
    "last_name": ("surname", STR),
    "team_id": INT,
    "team_code": STR,
    "jersey_number": ("jerseyNumber", INT),
    "position": STR,
    "role": STR,
    "shoots": STR,
    "height": STR,
    "height_inches": (without("heightValue", 0), INT),
    "weight_pounds": (without("weight", 0), INT),
    "birth_date": ("dateOfBirth", DATE),
    "hometown": STR,
    "rookie_or_veteran": ("rookieVeteran", STR),
    "matches": ("matches.season", INT),
    "headshot": ("headshot.url", STR),
}

MATCH = {
    "season": ("_season", INT),
    "match_id": ("id", INT),
    "match_type": ("type.name", STR),
    "competition": ("competitionName", STR),
    "week": ("weekNumber", INT),
    **_WHEN,
    **_side("home"),
    **_side("away"),
    "result": STR,
    **_STATUS,
    "attendance": (without("attendance", 0), INT),
    "duration": ("time.duration", STR),
}

TEAM_STATS = {
    "match_id": ("_match_id", INT),
    "home_away": ("_side", STR),
    "team_id": ("_team.id", INT),
    "team": ("_team.displayName", STR),
    "score": ("total", INT),
    "q1": INT,
    "q2": INT,
    "q3": INT,
    "q4": INT,
    "ot1": INT,
    "ot2": INT,
    "shots_on_goal": ("_stats.SHOT_ON_GOAL", INT),
    "faceoffs": ("_stats.FACEOFF", INT),
    "faceoffs_won": ("_stats.FACEOFF_WIN", INT),
    "power_plays": ("_stats.POWER_PLAY", INT),
    "power_play_goals": ("_stats.GOAL_POWER_PLAY", INT),
    "penalty_minutes": ("_stats.PENALTY_MINUTES", INT),
}


def _seconds(row: dict[str, Any]) -> Any:
    return at(row, "TIME_ON_FIELD_GK.valueDisplay")


PLAYER_STATS = {
    "match_id": ("_match_id", INT),
    "team_id": ("_player.team_id", INT),
    "player_id": ("_player_id", INT),
    "player": ("_player.fullname", STR),
    "jersey_number": ("_player.jerseyNumber", INT),
    "goals": ("GOAL.value", INT),
    "assists": ("ASSIST_GOAL.value", INT),
    "points": ("POINTS.value", INT),
    "shots_on_goal": ("SHOT_ON_GOAL.value", INT),
    "loose_balls": ("LOOSE_BALL.value", INT),
    "turnovers": ("TURNOVER.value", INT),
    "caused_turnovers": ("TURNOVER_CAUSED.value", INT),
    "blocked_shots": ("BLOCKED_SHOT.value", INT),
    "penalty_minutes": ("PENALTY_MINUTES.value", INT),
    "saves": ("SAVE.value", INT),
    "goals_allowed": ("GOAL_ALLOWED.value", INT),
    "goalkeeper_seconds": (_seconds, INT),
    "goalkeeper_win": ("GOALKEEPER_WIN.value", INT),
    "goalkeeper_loss": ("GOALKEEPER_LOSS.value", INT),
}

GOALS = {
    "match_id": ("_match_id", INT),
    "period": ("_period", INT),
    "time_remaining": ("remaining_time", STR),
    "team_id": INT,
    "team": ("team_name", STR),
    "player_id": ("player.id", INT),
    "player": ("player.fullname", STR),
    "power_play_goal": BOOL,
    "home_score": ("current_score.home", INT),
    "away_score": ("current_score.away", INT),
}

PENALTIES = {
    "match_id": ("_match_id", INT),
    "period": ("_period", INT),
    "time_remaining": ("remainingTime", STR),
    "team_id": ("squad.id", INT),
    "team": ("squad.displayName", STR),
    "player_id": ("player.id", INT),
    "player": ("player.fullname", STR),
    "penalty": ("penaltyName", STR),
    "length": ("displayValue", STR),
}


def _keyed(node: Any) -> Iterator[tuple[str, dict[str, Any]]]:
    """The members of an object whose keys are ids, with those ids."""
    for key, row in (node if isinstance(node, dict) else {}).items():
        if isinstance(row, dict):
            yield key, row


def _season_rows(raw: Any) -> list[dict[str, Any]]:
    season = request_of(raw).get("season")
    return [{**row, "_season": season} for _, row in _keyed(at(raw, "map"))]


def _by_period(raw: Any, key: str) -> list[dict[str, Any]]:
    match_id = at(raw, "details.id")
    groups = at(raw, key)
    return [
        {**event, "_match_id": match_id, "_period": period}
        for period in (groups if isinstance(groups, dict) else {})
        for event in nodes(groups, period)
    ]


def parse_nll_schedule(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match: date, venue, teams, score and status.

    Args:
        raw: What ``nll_schedule()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_schedule
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_schedule

            df = parse_nll_schedule(nll_schedule(phase="PO", season=2026, return_parsed=False))
            print(df.shape)
    """
    asked = request_of(raw)
    rows = [
        {**match, "_week": week, "_season": asked.get("season"), "_phase": asked.get("phase")}
        for week in nodes(raw)
        for match in nodes(week, "matches")
    ]
    return table(rows, SCHEDULE, return_as_pandas)


def parse_nll_standings(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team: record, goals for and against, and place.

    Args:
        raw: What ``nll_standings()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_standings
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_standings

            df = parse_nll_standings(nll_standings(season=2026, return_parsed=False))
            print(df.shape)
    """
    groups = at(raw, "standings_pretty")
    rows = [
        {**row, "_season": request_of(raw).get("season")}
        for group in (groups if isinstance(groups, dict) else {}).values()
        for row in (group if isinstance(group, list) else [])
        if isinstance(row, dict)
    ]
    return table(rows, STANDINGS, return_as_pandas)


def parse_nll_teams(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team of the season.

    Args:
        raw: What ``nll_teams()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_teams
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_teams

            df = parse_nll_teams(nll_teams(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_season_rows(raw), TEAMS, return_as_pandas)


def parse_nll_players(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of the season: team, position, size, birth date and hometown.

    Args:
        raw: What ``nll_players()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_players
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_players

            df = parse_nll_players(nll_players(season=2026, team_id=540, return_parsed=False))
            print(df.shape)
    """
    return table(_season_rows(raw), PLAYERS, return_as_pandas)


def parse_nll_match(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the match's teams, score, venue and status.

    Args:
        raw: What ``nll_match()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_match
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_match

            df = parse_nll_match(nll_match(match_id=720098339, return_parsed=False))
            print(df.shape)
    """
    rows = [{**d, "_season": _end_year(d.get("seasonId"))} for d in nodes(raw, "details")]
    return table(rows, MATCH, return_as_pandas)


def _end_year(season_id: Any) -> int | None:
    return season_id + SEASON_OFFSET if isinstance(season_id, int) else None


def parse_nll_match_team_stats(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Two rows, home and away: score by quarter, shots, faceoffs, power plays and penalty minutes.

    Args:
        raw: What ``nll_match_team_stats()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_match_team_stats
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_match_team_stats

            df = parse_nll_match_team_stats(nll_match_team_stats(match_id=720098339, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {
            **box,
            "_side": side,
            "_match_id": at(raw, "details.id"),
            "_team": at(raw, f"details.{side}"),
            "_stats": at(raw, f"stats_squad.{side}"),
        }
        for side in _SIDES
        for box in nodes(raw, f"box_score.{side}")
    ]
    return table(rows, TEAM_STATS, return_as_pandas)


def parse_nll_match_player_stats(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: goals, assists, loose balls, turnovers and goalkeeping.

    Args:
        raw: What ``nll_match_player_stats()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_match_player_stats
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_match_player_stats

            df = parse_nll_match_player_stats(nll_match_player_stats(match_id=720098339, return_parsed=False))
            print(df.shape)
    """
    players = at(raw, "players")
    rows = [
        {
            **stats,
            "_player_id": player_id,
            "_player": players.get(player_id) if isinstance(players, dict) else None,
            "_match_id": at(raw, "details.id"),
        }
        for player_id, stats in _keyed(at(raw, "stats_players.player_stats"))
    ]
    return table(rows, PLAYER_STATS, return_as_pandas)


def parse_nll_match_goals(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per goal, in order: clock, scorer and the score after it.

    Args:
        raw: What ``nll_match_goals()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_match_goals
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_match_goals

            df = parse_nll_match_goals(nll_match_goals(match_id=720098339, return_parsed=False))
            print(df.shape)
    """
    return table(_by_period(raw, "goals"), GOALS, return_as_pandas)


def parse_nll_match_penalties(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per penalty: clock, player, call and length.

    Args:
        raw: What ``nll_match_penalties()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.lacrosse import nll_match_penalties
            from sportsdataverse.lacrosse.nll_parsers import parse_nll_match_penalties

            df = parse_nll_match_penalties(nll_match_penalties(match_id=720098339, return_parsed=False))
            print(df.shape)
    """
    return table(_by_period(raw, "penalties"), PENALTIES, return_as_pandas)
