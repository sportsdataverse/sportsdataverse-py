"""Parsers for the NCAA.com GraphQL API (``ncaa_gql_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, INT, STR, UTC, at, nodes, request_of, table, us_date
from sportsdataverse.dl_utils import underscore

__all__ = [
    "parse_ncaa_gql_boxscore",
    "parse_ncaa_gql_championship",
    "parse_ncaa_gql_game",
    "parse_ncaa_gql_pbp",
    "parse_ncaa_gql_schedule_dates",
    "parse_ncaa_gql_scoreboard",
    "parse_ncaa_gql_scoring_summary",
    "parse_ncaa_gql_team_stats",
]


def _side(side: str, key: str) -> Any:
    """A column source: ``key`` of the contest's home or away team."""

    def value(contest: dict[str, Any]) -> Any:
        return next((t.get(key) for t in nodes(contest, "teams") if t.get("isHome") is (side == "home")), None)

    return value


def _instant(path: str = "startTimeEpoch") -> Any:
    """A column source: an epoch in seconds (0 when the time is not set)."""

    def value(row: dict[str, Any]) -> Any:
        seconds = str(row.get(path) or "")
        return int(seconds) * 1000 if seconds.isdigit() else None

    return value


_STATE = {
    "status": ("gameState", STR),
    "status_detail": ("statusCodeDisplay", STR),
    "period": ("currentPeriod", STR),
}

SCHEDULE_DATES = {"date": (us_date("contestDate"), DATE), "week": INT, "games": ("count", INT)}

SCOREBOARD = {
    "contest_id": ("contestId", INT),
    "date": (us_date("startDate"), DATE),
    "start_time": (_instant(), UTC),
    "time_tba": ("tba", BOOL),
    **_STATE,
    "clock": ("contestClock", STR),
    "home_team": (_side("home", "nameShort"), STR),
    "home_team_slug": (_side("home", "seoname"), STR),
    "home_score": (_side("home", "score"), INT),
    "home_rank": (_side("home", "teamRank"), INT),
    "home_seed": (_side("home", "seed"), INT),
    "home_winner": (_side("home", "isWinner"), BOOL),
    "away_team": (_side("away", "nameShort"), STR),
    "away_team_slug": (_side("away", "seoname"), STR),
    "away_score": (_side("away", "score"), INT),
    "away_rank": (_side("away", "teamRank"), INT),
    "away_seed": (_side("away", "seed"), INT),
    "away_winner": (_side("away", "isWinner"), BOOL),
    "broadcaster": ("broadcasterName", STR),
    "championship_id": ("championshipId", INT),
    "championship_round": ("roundDescription", STR),
}

GAME = {
    "contest_id": ("id", INT),
    "sport_code": ("sportCode", STR),
    "division": INT,
    "season": ("seasonYear", INT),
    "start_time": (_instant(), UTC),
    **_STATE,
    "home_team_id": (_side("home", "teamId"), INT),
    "home_team": (_side("home", "nameShort"), STR),
    "home_team_slug": (_side("home", "seoname"), STR),
    "home_score": (_side("home", "score"), INT),
    "home_rank": (_side("home", "teamRank"), INT),
    "home_seed": (_side("home", "seed"), INT),
    "home_winner": (_side("home", "isWinner"), BOOL),
    "home_record": (_side("home", "record"), STR),
    "away_team_id": (_side("away", "teamId"), INT),
    "away_team": (_side("away", "nameShort"), STR),
    "away_team_slug": (_side("away", "seoname"), STR),
    "away_score": (_side("away", "score"), INT),
    "away_rank": (_side("away", "teamRank"), INT),
    "away_seed": (_side("away", "seed"), INT),
    "away_winner": (_side("away", "isWinner"), BOOL),
    "away_record": (_side("away", "record"), STR),
    "network": STR,
    "venue": ("location.venue", STR),
    "city": ("location.city", STR),
    "state": ("location.stateUsps", STR),
    "championship": ("championship.title", STR),
    "championship_round": ("championshipGame.round.title", STR),
    "has_boxscore": ("hasBoxscore", BOOL),
    "has_pbp": ("hasPbp", BOOL),
    "has_team_stats": ("hasTeamStats", BOOL),
    "has_scoring_summary": ("hasScoringSummary", BOOL),
}

_TEAM = {"contest_id": INT, "sport_code": STR, "team_id": INT, "team": STR, "home_away": STR}

BOXSCORE = {
    **_TEAM,
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "jersey": ("number", INT),
    "position": STR,
    "starter": BOOL,
    "participated": BOOL,
    "stat_group": STR,
    "stat": STR,
    "value": STR,
}

TEAM_STATS = {**_TEAM, "stat_group": STR, "stat": STR, "value": STR}

PBP = {
    "contest_id": INT,
    "play_number": INT,
    "period": INT,
    "period_name": STR,
    "clock": STR,
    "team_id": INT,
    "team": STR,
    "play_text": STR,
    "down_distance": ("driveText", STR),
    "home_score": ("homeScore", INT),
    "away_score": ("visitorScore", INT),
}

SCORING_SUMMARY = {
    "contest_id": INT,
    "period_name": STR,
    "clock": ("time", STR),
    "team_id": ("teamId", INT),
    "team": STR,
    "score_type": ("scoreType", STR),
    "score_text": ("scoreText", STR),
    "home_score": ("homeScore", INT),
    "away_score": ("visitScore", INT),
}

CHAMPIONSHIP = {
    "championship_id": INT,
    "championship": STR,
    "season": INT,
    "bracket_position_id": ("bracketPositionId", INT),
    "next_bracket_position_id": ("victorBracketPositionId", INT),
    "contest_id": ("contestId", INT),
    "date": (us_date("startDate"), DATE),
    "start_time": (_instant(), UTC),
    **_STATE,
    "home_team": (_side("home", "nameShort"), STR),
    "home_team_slug": (_side("home", "seoname"), STR),
    "home_score": (_side("home", "score"), INT),
    "home_seed": (_side("home", "seed"), INT),
    "home_winner": (_side("home", "isWinner"), BOOL),
    "away_team": (_side("away", "nameShort"), STR),
    "away_team_slug": (_side("away", "seoname"), STR),
    "away_score": (_side("away", "score"), INT),
    "away_seed": (_side("away", "seed"), INT),
    "away_winner": (_side("away", "isWinner"), BOOL),
    "broadcaster": ("broadcaster.name", STR),
}


def _teams(payload: Any) -> dict[Any, dict[str, Any]]:
    """Team id -> the row head naming that team."""
    return {
        int(t["teamId"]): {"team": t.get("nameShort"), "home_away": "home" if t.get("isHome") else "away"}
        for t in nodes(payload, "teams")
        if str(t.get("teamId") or "").isdigit()
    }


def _group(player: dict[str, Any]) -> str | None:
    """Football repeats a player once per ``category`` (rushing, passing, ...)."""
    return underscore(player["category"]) if player.get("category") else None


def _stats(stats: Any, group: str | None = None) -> list[dict[str, Any]]:
    """One row per statistic. A nested object (football's passing, rushing, ...) names the group."""
    rows: list[dict[str, Any]] = []
    for name, value in stats.items() if isinstance(stats, dict) else []:
        if isinstance(value, dict):
            rows += _stats(value, underscore(name))
        elif name not in _NOT_STATS and value is not None and not isinstance(value, (list, bool)):
            rows.append({"stat_group": group, "stat": underscore(name), "value": value})
    return rows


_NOT_STATS = {
    "__typename",
    "firstName",
    "lastName",
    "position",
    "number",
    "starter",
    "participated",
    "id",
    "teamId",
    "year",
    "elig",
    "category",
}


def _team_boxes(raw: Any) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """(row head, box) of each team in a box score answer."""
    box = at(raw, "data.boxscore")
    teams = _teams(box)
    return [
        (
            {
                "contest_id": at(box, "contestId"),
                "sport_code": at(box, "sportCode"),
                "team_id": team.get("teamId"),
                **teams.get(team.get("teamId"), {}),
            },
            team,
        )
        for team in nodes(box, "teamBoxscore")
    ]


def parse_ncaa_gql_schedule_dates(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per date (football: per week) a sport and division has games on.

    Args:
        raw: The ``schedules`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE_DATES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_schedule_dates
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_schedule_dates

            raw = ncaa_gql_schedule_dates(division=1, season=2026, sport_code="WVB", return_parsed=False)
            df = parse_ncaa_gql_schedule_dates(raw)
            print(df.shape)
    """
    return table(nodes(raw, "data.schedules.games"), SCHEDULE_DATES, return_as_pandas)


def parse_ncaa_gql_scoreboard(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game of a date (football: of a week).

    Args:
        raw: The ``contests`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCOREBOARD` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_scoreboard
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_scoreboard

            raw = ncaa_gql_scoreboard(contest_date="12/17/2026", division=1, season=2026, sport_code="WVB", return_parsed=False)
            df = parse_ncaa_gql_scoreboard(raw)
            print(df.shape)
    """
    return table(nodes(raw, "data.contests"), SCOREBOARD, return_as_pandas)


def parse_ncaa_gql_game(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: a game's teams, score, venue, and which other functions have data for it.

    Args:
        raw: The ``contests`` answer for one game.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`GAME` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_game
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_game

            df = parse_ncaa_gql_game(ncaa_gql_game(contest_id=6645228, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data.contests"), GAME, return_as_pandas)


def parse_ncaa_gql_boxscore(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per statistic per player.

    Every sport records different statistics, so each is a row and its value is text, as published.

    Args:
        raw: The ``boxscore`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BOXSCORE` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_boxscore
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_boxscore

            df = parse_ncaa_gql_boxscore(ncaa_gql_boxscore(contest_id=6645228, sport_code="WVB", return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**{k: v for k, v in player.items() if not isinstance(v, dict)}, **head, **stat}
        for head, team in _team_boxes(raw)
        for player in nodes(team, "playerStats")
        for stat in _stats(player, _group(player))
    ]
    return table(rows, BOXSCORE, return_as_pandas)


def parse_ncaa_gql_team_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per statistic per team.

    Every sport records different statistics, so each is a row and its value is text, as published.

    Args:
        raw: The team statistics answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_team_stats
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_team_stats

            raw = ncaa_gql_team_stats(contest_id=6645228, sport_code="WVB", return_parsed=False)
            df = parse_ncaa_gql_team_stats(raw)
            print(df.shape)
    """
    rows = [{**head, **stat} for head, team in _team_boxes(raw) for stat in _stats(team.get("teamStats"))]
    return table(rows, TEAM_STATS, return_as_pandas)


def parse_ncaa_gql_pbp(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per play.

    The running score is filled on scoring plays only in most sports.

    Args:
        raw: The ``playbyplay`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PBP` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_pbp
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_pbp

            df = parse_ncaa_gql_pbp(ncaa_gql_pbp(contest_id=6645228, sport_code="WVB", return_parsed=False))
            print(df.shape)
    """
    game = at(raw, "data.playbyplay")
    teams = _teams(game)
    plays = [
        {
            **play,
            "contest_id": at(game, "contestId"),
            "period": period.get("periodNumber"),
            "period_name": period.get("periodDisplay"),
            "clock": play.get("clock") or block.get("clock"),
            "team_id": block.get("teamId") or play.get("teamId") or None,
            "play_text": play.get("playText") or play.get("eventDescription"),
        }
        for period in nodes(game, "periods")
        for block in nodes(period, "playbyplayStats")
        for play in nodes(block, "plays") or [block]
    ]
    rows = [{**p, "play_number": i, "team": teams.get(p["team_id"], {}).get("team")} for i, p in enumerate(plays, 1)]
    return table(rows, PBP, return_as_pandas)


def parse_ncaa_gql_scoring_summary(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per score, for the sports that publish a summary (football, soccer, field hockey, ...).

    Args:
        raw: The ``scoringSummary`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCORING_SUMMARY` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_scoring_summary
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_scoring_summary

            df = parse_ncaa_gql_scoring_summary(ncaa_gql_scoring_summary(contest_id=6640609, return_parsed=False))
            print(df.shape)
    """
    summary = at(raw, "data.scoringSummary")
    teams = _teams(summary)
    rows = [
        {
            **score,
            "contest_id": request_of(raw).get("contest_id"),
            "period_name": period.get("title"),
            "team": teams.get(int(score.get("teamId") or 0), {}).get("team"),
        }
        for period in nodes(summary, "periods")
        for score in nodes(period, "summary")
    ]
    return table(rows, SCORING_SUMMARY, return_as_pandas)


def parse_ncaa_gql_championship(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per bracket game of an NCAA championship.

    Args:
        raw: The ``championships`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CHAMPIONSHIP` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.ncaa_gql import ncaa_gql_championship
            from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_championship

            raw = ncaa_gql_championship(division=1, sport_url="volleyball-women", year=2026, return_parsed=False)
            df = parse_ncaa_gql_championship(raw)
            print(df.shape)
    """
    rows = [
        {
            **game,
            "championship_id": championship.get("championshipId"),
            "championship": championship.get("title"),
            "season": championship.get("season"),
        }
        for championship in nodes(raw, "data.championships")
        for game in nodes(championship, "games")
    ]
    return table(rows, CHAMPIONSHIP, return_as_pandas)
