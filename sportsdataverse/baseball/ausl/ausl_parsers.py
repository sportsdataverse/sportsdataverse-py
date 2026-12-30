"""Parsers for the Athletes Unlimited Softball League's site tables.

A table's cells are read by the name over their column, so a column the site moves or leaves out changes no other.
Players and clubs have no ids there: a player is a last name and an initial, a club a nickname or a short code.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, nodes, request_of, table, without

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl

__all__ = [
    "parse_ausl_player_batting",
    "parse_ausl_player_fielding",
    "parse_ausl_player_pitching",
    "parse_ausl_schedule",
    "parse_ausl_standings",
    "parse_ausl_team_batting",
    "parse_ausl_team_fielding",
    "parse_ausl_team_pitching",
]

#: The club that plays in each place the schedule names.
CLUBS = {
    "Chicago": "Bandits",
    "Utah": "Talons",
    "Texas": "Volts",
    "Carolina": "Blaze",
    "Portland": "Cascade",
    "Oklahoma City": "Spark",
}
_RESULT = re.compile(r"(.+?) (\d+), (.+?) (\d+)")
_PLAYOFF_MARK = "ˣ"


def _rows(raw: Any) -> list[dict[str, Any]]:
    """Every row as ``{column: text}``, in upper case, with the season asked for."""
    season = request_of(raw).get("season")
    found = []
    for grid in nodes(raw, "tables"):
        names = [str(name).upper() for name in grid.get("columns") or []]
        # the 2025 batting table heads its stolen bases "2B", as it does the doubles before them
        if names.count("2B") == 2:
            names[len(names) - 1 - names[::-1].index("2B")] = "SB"
        found += [
            {**dict(zip(names, row.get("cells") or [], strict=False)), "season": season} for row in nodes(grid, "rows")
        ]
    return found


def _part(column: str, number: int) -> Callable[[dict[str, Any]], str | None]:
    """One side of a text such as ``"16-9"``."""

    def value(row: dict[str, Any]) -> str | None:
        parts = str(row.get(column) or "").split("-")
        return parts[number] if len(parts) == 2 else None

    return value


def _outs(row: dict[str, Any]) -> int | None:
    """Innings such as ``"11.1"``, eleven and a third, as outs."""
    value = row.get("IP")
    if value is None or str(value).strip().lower() in {"", "-", "--", "n/a"}:
        return None
    match = re.fullmatch(r"([0-9]+)(?:\.([012]))?", str(value).strip())
    if not match:
        raise ValueError("Expected whole innings and zero to two outs")
    return int(match[1]) * 3 + int(match[2] or 0)


def _day(row: dict[str, Any]) -> dt.date | None:
    """``"June 9"`` of the season's year."""
    if not row.get("DATE") or not row.get("season"):
        return None
    return dt.datetime.strptime(f"{row['DATE']} {row['season']}", "%B %d %Y").date()


def _club(column: str) -> Callable[[dict[str, Any]], str | None]:
    """A club's name without the mark of a playoff place."""
    return lambda row: str(row.get(column) or "").rstrip(_PLAYOFF_MARK).strip() or None


def _positions(row: dict[str, Any]) -> str | None:
    return str(row.get("POS") or "").replace("-", ", ") or None


_BATTING = {
    "games": ("G", INT),
    "at_bats": ("AB", INT),
    "runs": ("R", INT),
    "hits": ("H", INT),
    "doubles": ("2B", INT),
    "triples": ("3B", INT),
    "home_runs": ("HR", INT),
    "runs_batted_in": ("RBI", INT),
    "walks": ("BB", INT),
    "stolen_bases": ("SB", INT),
    "caught_stealing": ("CS", INT),
    "batting_average": ("AVG", FLOAT),
    "on_base_percentage": ("OBP", FLOAT),
    "slugging_percentage": ("SLG", FLOAT),
    "ops": ("OPS", FLOAT),
}
_PITCHING = {
    "wins": (_part("W-L", 0), INT),
    "losses": (_part("W-L", 1), INT),
    "saves": ("SV", INT),
    "innings_pitched": ("IP", STR),
    "outs_recorded": (_outs, INT),
    "earned_run_average": ("ERA", FLOAT),
    "hits_allowed": ("H", INT),
    "runs_allowed": ("R", INT),
    "earned_runs": ("ER", INT),
    "home_runs_allowed": ("HR", INT),
    "walks": ("BB", INT),
    "strikeouts": ("SO", INT),
    "hit_batters": ("HB", INT),
    "opponent_batting_average": ("B/AVG", FLOAT),
    "complete_games": ("CG", INT),
    "shutouts": ("SHO", INT),
}
_FIELDING = {
    "putouts": ("PO", INT),
    "assists": ("A", INT),
    "errors": ("E", INT),
    "fielding_percentage": ("FPCT", FLOAT),
    "double_plays": ("DP", INT),
    "stolen_bases_allowed": ("SB", INT),
    "runners_caught_stealing": ("CS", INT),
}
# a player who had more than one club has a dash for it
_PLAYER = {"season": INT, "team": (without("TEAM", "\u2013", "-"), STR), "player": ("ATHLETE", STR)}
_TEAM = {"season": INT, "team": ("TEAM", STR)}
PLAYER_BATTING = {**_PLAYER, **_BATTING}
PLAYER_PITCHING = {**_PLAYER, "games": ("G", INT), "games_started": ("GS", INT), **_PITCHING}
PLAYER_FIELDING = {**_PLAYER, "positions": (_positions, STR), **_FIELDING}
TEAM_BATTING = {**_TEAM, **_BATTING}
TEAM_PITCHING = {**_TEAM, "pitching_appearances": ("G", INT), **_PITCHING}
TEAM_FIELDING = {**_TEAM, **_FIELDING}
STANDINGS = {
    "season": INT,
    "team": (_club("TEAM"), STR),
    "made_playoffs": (lambda row: _PLAYOFF_MARK in str(row.get("TEAM")), BOOL),
    "wins": ("W", INT),
    "losses": ("L", INT),
    "win_percentage": ("PCT", FLOAT),
    "streak": ("STRK", STR),
    "runs_scored": ("RS", INT),
    "runs_allowed": ("RA", INT),
    "run_differential": ("DIFF", INT),
}
SCHEDULE = {
    "season": INT,
    "game_date": (_day, DATE),
    "away_city": STR,
    "away_team": STR,
    "home_city": STR,
    "home_team": STR,
    "away_score": INT,
    "home_score": INT,
    "result": ("RESULT", STR),
    "label": ("GAME LABEL", STR),
    "is_playoff": BOOL,
}


def _game(row: dict[str, Any]) -> dict[str, Any]:
    """A schedule row with its clubs and scores.

    The result names the winner first. One name that is a club of the two places settles who is who, since the site has
    printed a result with another club's name in it.
    """
    away, _, home = str(row.get("MATCHUP") or "").partition(" at ")
    label = str(row.get("GAME LABEL") or "")
    game = {
        **row,
        "away_city": away,
        "home_city": home,
        "away_team": CLUBS.get(away),
        "home_team": CLUBS.get(home),
        "is_playoff": "Championship" in label or "Play-In" in label,
    }
    result = _RESULT.fullmatch(str(row.get("RESULT") or ""))
    if result:
        winner, won, loser, lost = result.groups()
        if winner == game["home_team"] or loser == game["away_team"]:
            game["home_score"], game["away_score"] = won, lost
        elif winner == game["away_team"] or loser == game["home_team"]:
            game["home_score"], game["away_score"] = lost, won
    return game


def parse_ausl_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game, in the order of the schedule.

    Args:
        raw: The schedule page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_schedule
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_schedule

            df = parse_ausl_schedule(ausl_schedule(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table([_game(row) for row in _rows(raw)], SCHEDULE, return_as_pandas)


def parse_ausl_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club, in the order of the standings.

    Args:
        raw: The standings page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_standings
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_standings

            df = parse_ausl_standings(ausl_standings(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), STANDINGS, return_as_pandas)


def parse_ausl_player_batting(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per batter.

    Args:
        raw: The batting page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_BATTING` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_player_batting
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_player_batting

            df = parse_ausl_player_batting(ausl_player_batting(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), PLAYER_BATTING, return_as_pandas)


def parse_ausl_player_pitching(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pitcher.

    Args:
        raw: The pitching page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_PITCHING` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_player_pitching
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_player_pitching

            df = parse_ausl_player_pitching(ausl_player_pitching(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), PLAYER_PITCHING, return_as_pandas)


def parse_ausl_player_fielding(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per fielder.

    Args:
        raw: The fielding page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_FIELDING` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_player_fielding
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_player_fielding

            df = parse_ausl_player_fielding(ausl_player_fielding(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), PLAYER_FIELDING, return_as_pandas)


def parse_ausl_team_batting(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club.

    Args:
        raw: The club batting page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_BATTING` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_team_batting
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_team_batting

            df = parse_ausl_team_batting(ausl_team_batting(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), TEAM_BATTING, return_as_pandas)


def parse_ausl_team_pitching(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club.

    Args:
        raw: The club pitching page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_PITCHING` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_team_pitching
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_team_pitching

            df = parse_ausl_team_pitching(ausl_team_pitching(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), TEAM_PITCHING, return_as_pandas)


def parse_ausl_team_fielding(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club.

    Args:
        raw: The club fielding page's tables.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_FIELDING` columns.

    Example:
        Quick start::

            from sportsdataverse.baseball.ausl import ausl_team_fielding
            from sportsdataverse.baseball.ausl.ausl_parsers import parse_ausl_team_fielding

            df = parse_ausl_team_fielding(ausl_team_fielding(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), TEAM_FIELDING, return_as_pandas)
