"""Parsers for the API behind Major League Volleyball's site, whose statistics come from Volley Station."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, STR, UTC, at, nodes, request_of, table

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl

__all__ = [
    "parse_mlv_player_match_stats",
    "parse_mlv_player_stats",
    "parse_mlv_roster",
    "parse_mlv_rosters",
    "parse_mlv_schedule",
    "parse_mlv_seasons",
    "parse_mlv_standings",
    "parse_mlv_team_match_stats",
    "parse_mlv_team_stats",
    "parse_mlv_teams",
]


def _first(path: str, key: str) -> Callable[[dict[str, Any]], Any]:
    """``key`` of the first object in the list at ``path``."""
    return lambda row: next((node.get(key) for node in nodes(row, path)), None)


def _height(row: dict[str, Any]) -> int | None:
    """Feet and inches as inches."""
    feet, inches = row.get("height_feet"), row.get("height_inches")
    return None if feet is None else int(feet) * 12 + int(inches or 0)


SEASONS = {"season": ("title", INT), "season_id": INT, "schedule_id": ("id", INT)}
TEAMS = {
    "team_id": ("id", INT),
    "team": ("name", STR),
    "abbreviation": STR,
    "slug": STR,
    "color": STR,
    "text_color": STR,
    "current_roster_id": INT,
    "current_season_id": INT,
}
SCHEDULE = {
    "match_id": ("id", INT),
    "season_id": INT,
    "start_time": ("start_datetime", UTC),
    "is_time_tba": (lambda row: row.get("tba") not in (None, "non_tba"), BOOL),
    "status": STR,
    "home_team_id": INT,
    "home_team": STR,
    "home_sets": INT,
    "away_team_id": INT,
    "away_team": STR,
    "away_sets": INT,
    "is_neutral": (lambda row: row.get("venue_type") == "neutral", BOOL),
    "arena": ("location", STR),
    "title": STR,
    "label": ("stage", STR),
    "volley_station_match_id": INT,
}
STANDINGS = {
    "schedule_id": INT,
    "place": INT,
    "team_id": INT,
    "team": ("team.name", STR),
    "wins": ("overall_wins", INT),
    "losses": ("overall_loses", INT),
    "win_percentage": ("overall_win_pct", FLOAT),
    "standings_points": ("points", INT),
    "home_wins": INT,
    "home_losses": ("home_loses", INT),
    "away_wins": INT,
    "away_losses": ("away_loses", INT),
    "neutral_wins": INT,
    "neutral_losses": ("neutral_loses", INT),
    "wins_3_0": ("score_3_0", INT),
    "wins_3_1": ("score_3_1", INT),
    "wins_3_2": ("score_3_2", INT),
    "losses_2_3": ("score_2_3", INT),
    "sets_won": ("won_sets", INT),
    "sets_lost": ("loss_sets", INT),
    "points_won": ("won_points", INT),
    "points_lost": ("loss_points", INT),
}
ROSTERS = {
    "roster_id": ("id", INT),
    "season_id": INT,
    "team_id": INT,
    "team": ("team.name", STR),
    "roster": ("name", STR),
}
ROSTER = {
    "roster_id": INT,
    "player_roster_id": ("id", INT),
    "player_id": INT,
    "player": ("player.full_name", STR),
    "jersey_number": INT,
    "position": (_first("player_positions", "name"), STR),
    "position_abbreviation": (_first("player_positions", "abbreviation"), STR),
    "height_inches": (_height, INT),
    "college": STR,
    "hometown": ("player.hometown", STR),
    "years_in_league": ("years_in_the_league", INT),
    "roster_status": ("league_category", STR),
}
_TOTALS = {
    "matches_played": ("played_matches", INT),
    "matches_won": ("won_matches", INT),
    "sets_played": ("played_sets", INT),
    "sets_won": ("won_sets", INT),
    "points": ("sum_points", INT),
    "side_out_points": ("side_out", INT),
    "break_points": ("points", INT),
    "kills": ("spike_win", INT),
    "attack_attempts": ("spike_total", INT),
    "kill_percentage": ("spike_ratio", FLOAT),
    "hitting_efficiency": ("spike_eff", FLOAT),
    "assists": INT,
    "aces": ("serve_win", INT),
    "blocks": ("block_win", INT),
    "digs": ("successful_digs", INT),
    "side_out_attempts": INT,
    "break_point_attempts": INT,
}
PLAYER_STATS = {
    "season_id": INT,
    "player_id": ("player_roster.player_id", INT),
    "player": ("player_roster.player.full_name", STR),
    "team_id": ("player_roster.roster.team_id", INT),
    "team": ("player_roster.roster.team.name", STR),
    "roster_id": ("player_roster.roster_id", INT),
    "player_roster_id": INT,
    **_TOTALS,
}
_OPPONENT = {
    "opponent_kill_percentage": ("opp_spike_ratio", FLOAT),
    "opponent_hitting_efficiency": ("opp_spike_eff", FLOAT),
}
TEAM_STATS = {
    "season_id": INT,
    "team_id": ("roster.team_id", INT),
    "team": ("roster.team.name", STR),
    "roster_id": INT,
    **_TOTALS,
    "opponent_kills": ("opp_spike_win", INT),
    "opponent_attack_attempts": ("opp_spike_total", INT),
    **_OPPONENT,
}
_MATCH = {"match_id": ("schedule_event_id", INT), "start_time": ("schedule_event.start_datetime", UTC)}
TEAM_MATCH_STATS = {
    **_MATCH,
    "team_id": INT,
    "team": ("team.name", STR),
    "opponent_id": ("opponent_team_id", INT),
    "opponent": ("opponentTeam.name", STR),
    "is_winner": ("won_matches", BOOL),
    **{name: spec for name, spec in _TOTALS.items() if name not in {"matches_played", "matches_won"}},
    **_OPPONENT,
}


def _libero(row: dict[str, Any]) -> bool | None:
    """The site numbers a club's liberos 1 and 2, and everyone else 0."""
    number = row.get("libero")
    return None if number is None else bool(number)


_GRADES = {"error": "err", "win": "win", "minus": "minus", "plus": "plus", "half_point": "hp", "exclamation": "ex"}


def _graded(name: str, key: str) -> dict[str, Any]:
    """The six grades Volley Station gives a skill."""
    return {f"{name}_{grade}": (f"{key}_{code}", INT) for grade, code in _GRADES.items()}


PLAYER_MATCH_STATS = {
    **_MATCH,
    "season_id": ("schedule_event.season_id", INT),
    "team_id": INT,
    "team": ("team.name", STR),
    "opponent_id": ("opponent_team_id", INT),
    "is_home": BOOL,
    "player_id": INT,
    "player": ("player.full_name", STR),
    "jersey_number": ("number", INT),
    "is_libero": (_libero, BOOL),
    "sets_played": ("played_sets", INT),
    "points": (lambda row: _sum(row, "points", "side_out"), INT),
    "side_out_points": ("side_out", INT),
    "break_points": ("points", INT),
    "kills": ("spike_win", INT),
    "attack_errors": INT,
    "attack_attempts": INT,
    "hitting_efficiency": ("efficiency", FLOAT),
    "assists": INT,
    "aces": ("serve_win", INT),
    "service_errors": INT,
    "blocks": INT,
    "digs": INT,
    "ball_handling_errors": INT,
    "side_out_attempts": INT,
    "side_out_errors": ("side_out_err", INT),
    "break_point_attempts": INT,
    "break_point_errors": ("break_point_err", INT),
    **_graded("serve", "serve"),
    **_graded("reception", "rec"),
    **_graded("attack", "spike"),
    **_graded("first_ball", "first_ball_side_out"),
    "positive_blocks": ("block_plus", INT),
}


def _sum(row: dict[str, Any], *keys: str) -> int | None:
    values = [row.get(key) for key in keys]
    return None if None in values else sum(int(v) for v in values if v is not None)


#: A playoff match names its clubs with their seed: ``"#1 Omaha Supernovas"``, ``"No. 2 Dallas Pulse"``.
_SEED = re.compile(r"^(?:#|No\.\s*)\d+\s+")


def _clubs(rows: list[dict[str, Any]]) -> dict[Any, str]:
    """The clubs' names by id. The site leaves a club's name out of some matches and has it in others."""
    return {
        row.get(f"{prefix}_team_id"): _SEED.sub("", str(row[f"{prefix}_team_name"]))
        for row in rows
        for prefix in ("first", "second")
        if row.get(f"{prefix}_team_name")
    }


def _sides(row: dict[str, Any], clubs: dict[Any, str]) -> dict[str, Any]:
    """A match with its clubs by venue: the first one is the visitor when the venue is ``away``."""
    home, away = ("second", "first") if row.get("venue_type") == "away" else ("first", "second")
    return {
        **row,
        **{
            f"{side}_{name}": value
            for side, prefix in (("home", home), ("away", away))
            for name, value in (
                ("team_id", row.get(f"{prefix}_team_id")),
                ("team", clubs.get(row.get(f"{prefix}_team_id"))),
                ("sets", row.get(f"{prefix}_team_score")),
            )
        },
    }


def _season(raw: Any) -> dict[str, Any]:
    return {"season_id": request_of(raw).get("filter[season_id]")}


def parse_mlv_seasons(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per season, with the ids the other functions take.

    Args:
        raw: The ``schedules`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SEASONS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_seasons
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_seasons

            df = parse_mlv_seasons(mlv_seasons(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), SEASONS, return_as_pandas)


def parse_mlv_teams(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club, with past and coming ones, all-star teams and placeholders of the schedule.

    Args:
        raw: The ``teams`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAMS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_teams
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_teams

            df = parse_mlv_teams(mlv_teams(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), TEAMS, return_as_pandas)


def parse_mlv_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match, by start time.

    Args:
        raw: The ``schedule-events`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_schedule
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_schedule

            df = parse_mlv_schedule(mlv_schedule(season_id=36, return_parsed=False))
            print(df.shape)
    """
    rows = nodes(raw, "data")
    clubs = _clubs(rows)
    return table([_sides(row, clubs) for row in rows], SCHEDULE, return_as_pandas)


def parse_mlv_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club, in the order of the standings.

    Args:
        raw: The ``standings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_standings
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_standings

            df = parse_mlv_standings(mlv_standings(schedule_id=74, return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, "place": place} for place, row in enumerate(nodes(raw, "data"), start=1)]
    return table(rows, STANDINGS, return_as_pandas)


def parse_mlv_rosters(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club's roster of a season.

    Args:
        raw: The ``rosters`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTERS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_rosters
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_rosters

            df = parse_mlv_rosters(mlv_rosters(season_id=36, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), ROSTERS, return_as_pandas)


def parse_mlv_roster(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of a roster.

    Args:
        raw: The ``player-rosters`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTER` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_roster
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_roster

            df = parse_mlv_roster(mlv_roster(roster_id=278, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), ROSTER, return_as_pandas)


def parse_mlv_player_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player and roster: the season's totals.

    Args:
        raw: The ``player-stats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_player_stats
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_player_stats

            df = parse_mlv_player_stats(mlv_player_stats(season_id=36, team_id=5, return_parsed=False))
            print(df.shape)
    """
    return table([{**row, **_season(raw)} for row in nodes(raw, "data")], PLAYER_STATS, return_as_pandas)


def parse_mlv_team_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club: the season's totals, and its opponents' attack.

    Args:
        raw: The ``team-stats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_team_stats
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_team_stats

            df = parse_mlv_team_stats(mlv_team_stats(season_id=36, return_parsed=False))
            print(df.shape)
    """
    return table([{**row, **_season(raw)} for row in nodes(raw, "data")], TEAM_STATS, return_as_pandas)


def parse_mlv_team_match_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club per match.

    Args:
        raw: The ``team-stats/by/match`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_MATCH_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_team_match_stats
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_team_match_stats

            df = parse_mlv_team_match_stats(mlv_team_match_stats(season_id=36, team_id=5, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), TEAM_MATCH_STATS, return_as_pandas)


def parse_mlv_player_match_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player per match, players who did not play left out.

    Args:
        raw: The ``match-stats-sheet`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_MATCH_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import mlv_player_match_stats
            from sportsdataverse.volleyball.mlv_parsers import parse_mlv_player_match_stats

            df = parse_mlv_player_match_stats(mlv_player_match_stats(match_id=514, return_parsed=False))
            print(df.shape)
    """
    return table([row for row in nodes(raw, "data") if at(row, "played_sets")], PLAYER_MATCH_STATS, return_as_pandas)
