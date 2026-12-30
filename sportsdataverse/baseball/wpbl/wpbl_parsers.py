"""Parsers for the Women's Pro Baseball League's stats feed (``wpbl_*``).

Three things the feed gets wrong are put right here, each checked on every game of the 2026 season and playoffs:

* Pitch code ``P`` is labelled a pitchout and ``K`` "unknown". ``P`` is the ball put in play and ``K`` a called strike:
  read that way, 228 of 233 pitching lines have the pitches and strikes of the box score.
* ``runs_scored`` of a home run leaves out the batter. With the batter counted, the plays add up to the final score
  for 79 of 80 teams, against 32 of 80 as sent.
* Season batting has ``plate_appearances``, ``total_bases`` and ``slugging_percentage`` at 0, and an ``ops`` that is
  the on-base percentage alone. All four are worked out from the counts next to them.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, STR, STRS, UTC, at, nodes, request_of, table

__all__ = [
    "parse_wpbl_batting",
    "parse_wpbl_fielding",
    "parse_wpbl_leaders",
    "parse_wpbl_line_score",
    "parse_wpbl_pitches",
    "parse_wpbl_pitching",
    "parse_wpbl_play_by_play",
    "parse_wpbl_player",
    "parse_wpbl_player_stats",
    "parse_wpbl_roster",
    "parse_wpbl_schedule",
    "parse_wpbl_seasons",
    "parse_wpbl_standings",
    "parse_wpbl_team_stats",
    "parse_wpbl_teams",
]

Row = dict[str, Any]


def _final(row: Row) -> bool:
    return str(row.get("status") or "").startswith("Final")


def _score(side: str) -> Callable[[Row], int | None]:
    """A side's runs; the feed sends 0-0 for a game that was not played."""
    return lambda row: None if row.get("status") == "Not Started" else at(row, f"state.{side}_score")


def _innings(row: Row) -> int | None:
    """Innings of a final game that did not go the scheduled seven, from ``"Final - 8 innings"``."""
    m = re.search(r"(\d+) innings", str(row.get("status") or ""))
    return int(m[1]) if m else (7 if _final(row) else None)


# -- seasons, games, teams ------------------------------------------------------------------------------------------

SEASONS = {
    "season_id": STR,
    "season": ("_season", INT),
    "season_name": ("name", STR),
    "is_default": ("_default", BOOL),
}

SCHEDULE = {
    "season_id": STR,
    "game_id": STR,
    "game_type": STR,
    "start_time": ("scheduled_start", UTC),
    "status": STR,
    "is_final": (_final, BOOL),
    "innings": (_innings, INT),
    "away_team_id": STR,
    "away_team": ("away_team_name", STR),
    "away_score": (_score("away"), INT),
    "home_team_id": STR,
    "home_team": ("home_team_name", STR),
    "home_score": (_score("home"), INT),
    "counts_in_standings": BOOL,
    "is_weather_delay": ("presto_data.eventType.isWeatherDelay", BOOL),
    "completed_at": UTC,
    "updated_at": UTC,
}

STANDINGS = {
    "season_id": ("_season_id", STR),
    "rank": INT,
    "is_tied": ("tied", BOOL),
    "team_id": STR,
    "team": ("team_name", STR),
    "games_played": INT,
    "wins": INT,
    "losses": INT,
    "ties": INT,
    "winning_percentage": FLOAT,
    "games_behind": FLOAT,
    "runs_for": INT,
    "runs_against": INT,
    "run_differential": INT,
    "hits": ("hits_for", INT),
    "errors": INT,
    "left_on_base": ("team_lob", INT),
    "home_wins": ("home.wins", INT),
    "home_losses": ("home.losses", INT),
    "away_wins": ("away.wins", INT),
    "away_losses": ("away.losses", INT),
    "last_ten_wins": ("last_ten.wins", INT),
    "last_ten_losses": ("last_ten.losses", INT),
    "streak_type": ("streak.type", STR),
    "streak_length": ("streak.length", INT),
    "logo_url": STR,
}

LEADERS = {
    "season_id": ("_season_id", STR),
    "stat": ("_stat", STR),
    "rank": INT,
    "is_tied": ("tied", BOOL),
    "player_id": STR,
    "player": ("player_name", STR),
    "team_ids": STRS,
    "value": FLOAT,
    "games_played": INT,
}

TEAMS = {
    "season_id": STR,
    "team_id": STR,
    "team": ("team_name", STR),
    "team_code": ("rpi_value", STR),
    "team_url": STR,
    "logo_url": STR,
}


def _name(row: Row) -> str:
    return " ".join(filter(None, (row.get("first_name"), row.get("last_name"))))


ROSTER = {
    "team_id": STR,
    "player_id": STR,
    "player": (_name, STR),
    "first_name": STR,
    "last_name": STR,
    "position": STR,
    "uniform": STR,
    "bats": ("presto_data.data.bats", STR),
    "throws": ("presto_data.data.throws", STR),
    "is_active": BOOL,
    "player_status": STR,
    "profile_url": STR,
}


def parse_wpbl_seasons(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per season, the playoffs being a season of their own.

    Args:
        raw: What ``wpbl_seasons()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_seasons
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_seasons

            df = parse_wpbl_seasons(wpbl_seasons(return_parsed=False))
            print(df.shape)
    """

    def year(row: Row) -> int | None:
        m = re.search(r"\b(20\d\d)\b", str(row.get("name") or ""))
        return int(m[1]) if m else None

    default = at(raw, "default_season_id")
    rows = [{**r, "_season": year(r), "_default": r.get("season_id") == default} for r in nodes(raw, "seasons")]
    return table(rows, SEASONS, return_as_pandas)


def parse_wpbl_schedule(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per scheduled game.

    Args:
        raw: What ``wpbl_schedule()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_schedule
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_schedule

            df = parse_wpbl_schedule(wpbl_schedule(season_id="c9sgab9f9yx00z75", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "games"), SCHEDULE, return_as_pandas)


def parse_wpbl_standings(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team in rank order.

    Args:
        raw: What ``wpbl_standings()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_standings
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_standings

            df = parse_wpbl_standings(wpbl_standings(season_id="c9sgab9f9yx00z75", return_parsed=False))
            print(df.shape)
    """
    rows = [{**r, "_season_id": at(raw, "season_id")} for r in nodes(raw, "standings")]
    return table(rows, STANDINGS, return_as_pandas)


def parse_wpbl_leaders(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on the leaderboard.

    Args:
        raw: What ``wpbl_leaders()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_leaders
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_leaders

            df = parse_wpbl_leaders(wpbl_leaders(season_id="c9sgab9f9yx00z75", stat="era", return_parsed=False))
            print(df.shape)
    """
    head = {"_season_id": at(raw, "season_id"), "_stat": at(raw, "stat")}
    return table([{**r, **head} for r in nodes(raw, "leaders")], LEADERS, return_as_pandas)


def parse_wpbl_teams(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team.

    Args:
        raw: What ``wpbl_teams()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_teams
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_teams

            df = parse_wpbl_teams(wpbl_teams(season_id="c9sgab9f9yx00z75", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "teams"), TEAMS, return_as_pandas)


def parse_wpbl_roster(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on the team.

    Args:
        raw: What ``wpbl_roster()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_roster
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_roster

            df = parse_wpbl_roster(wpbl_roster(team_id="9f08or2mffx81409", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "players"), ROSTER, return_as_pandas)


def parse_wpbl_player(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """The player's one row.

    Args:
        raw: What ``wpbl_player()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_player
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_player

            df = parse_wpbl_player(wpbl_player(player_id="ow19tkcctx9fd643", return_parsed=False))
            print(df.shape)
    """
    return table([raw] if at(raw, "player_id") else [], ROSTER, return_as_pandas)


# -- season statistics ----------------------------------------------------------------------------------------------


def _sum(prefix: str, *weighted: tuple[str, int]) -> Callable[[Row], int | None]:
    """The weighted sum of a line's counts, or None without the line."""

    def total(row: Row) -> int | None:
        line = at(row, prefix) if prefix else row
        return sum(w * (line.get(k) or 0) for k, w in weighted) if isinstance(line, dict) and line else None

    return total


_season_pa = _sum(
    "batting", ("at_bats", 1), ("walks", 1), ("hit_by_pitch", 1), ("sacrifice_flies", 1), ("sacrifice_hits", 1)
)
_season_tb = _sum("batting", ("hits", 1), ("doubles", 1), ("triples", 2), ("home_runs", 3))


def _slugging(row: Row) -> float | None:
    at_bats, bases = at(row, "batting.at_bats"), _season_tb(row)
    return round(bases / at_bats, 3) if at_bats and bases is not None else None


def _ops(row: Row) -> float | None:
    on_base, slugging = at(row, "batting.on_base_percentage"), _slugging(row)
    return round(on_base + slugging, 3) if on_base is not None and slugging is not None else None


def _rate(path: str, per: str) -> Callable[[Row], float | None]:
    """A rate, null where nothing was attempted (the feed sends 0)."""
    return lambda row: at(row, path) if at(row, per) else None


_BATTING = {
    "batting_games": ("batting.games_played", INT),
    "plate_appearances": (_season_pa, INT),
    **{
        k: (f"batting.{k}", INT)
        for k in ("at_bats", "runs", "hits", "doubles", "triples", "home_runs", "rbi", "walks", "hit_by_pitch")
    },
    **{
        k: (f"batting.{k}", INT)
        for k in ("strikeouts", "sacrifice_hits", "sacrifice_flies", "stolen_bases", "caught_stealing")
    },
    "total_bases": (_season_tb, INT),
    "batting_average": (_rate("batting.batting_average", "batting.at_bats"), FLOAT),
    "on_base_percentage": (
        lambda row: at(row, "batting.on_base_percentage") if _season_pa(row) else None,
        FLOAT,
    ),
    "slugging_percentage": (_slugging, FLOAT),
    "ops": (_ops, FLOAT),
}
_PITCHING = {
    "pitching_games": ("pitching.games_played", INT),
    "pitching_games_started": ("pitching.games_started", INT),
    "outs_pitched": ("pitching.outs_pitched", INT),
    "innings_pitched": ("pitching.innings_pitched", STR),
    "hits_allowed": ("pitching.hits_allowed", INT),
    "runs_allowed": ("pitching.runs_allowed", INT),
    "earned_runs": ("pitching.earned_runs", INT),
    "era": (_rate("pitching.era", "pitching.outs_pitched"), FLOAT),
    "walks_allowed": ("pitching.walks", INT),
    "pitching_strikeouts": ("pitching.strikeouts", INT),
    "home_runs_allowed": ("pitching.home_runs_allowed", INT),
    "batters_faced": ("pitching.batters_faced", INT),
    "pitch_count": ("pitching.pitch_count", INT),
    "pitching_wins": ("pitching.wins", INT),
    "pitching_losses": ("pitching.losses", INT),
    "saves": ("pitching.saves", INT),
}
_FIELDING = {
    "fielding_games": ("fielding.games_played", INT),
    "putouts": ("fielding.putouts", INT),
    "assists": ("fielding.assists", INT),
    "errors": ("fielding.errors", INT),
    "total_chances": ("fielding.total_chances", INT),
    "passed_balls": ("fielding.passed_balls", INT),
    "fielding_percentage": (_rate("fielding.fielding_percentage", "fielding.total_chances"), FLOAT),
}

PLAYER_STATS = {
    "season_id": STR,
    "player_id": STR,
    "player": ("player_name", STR),
    "team_ids": ("_team_ids", STRS),
    **_BATTING,
    **_PITCHING,
    **_FIELDING,
}

TEAM_STATS = {
    "season_id": STR,
    "team_id": STR,
    "team": ("standing.team_name", STR),
    "wins": ("standing.wins", INT),
    "losses": ("standing.losses", INT),
    "ties": ("standing.ties", INT),
    **_BATTING,
    **_PITCHING,
    **_FIELDING,
}


def _stats_row(raw: Any, key: str) -> list[Row]:
    if not at(raw, key):
        return []
    return [{**raw, "_team_ids": [t.get("team_id") for t in nodes(raw, "team_splits")]}]


def parse_wpbl_player_stats(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """The player's one row of season totals.

    Args:
        raw: What ``wpbl_player_stats()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_player_stats
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_player_stats

            raw = wpbl_player_stats(player_id="ow19tkcctx9fd643", season_id="c9sgab9f9yx00z75", return_parsed=False)
            df = parse_wpbl_player_stats(raw)
            print(df.shape)
    """
    return table(_stats_row(raw, "player_id"), PLAYER_STATS, return_as_pandas)


def parse_wpbl_team_stats(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """The team's one row of season totals.

    Args:
        raw: What ``wpbl_team_stats()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_team_stats
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_team_stats

            raw = wpbl_team_stats(team_id="9f08or2mffx81409", season_id="c9sgab9f9yx00z75", return_parsed=False)
            df = parse_wpbl_team_stats(raw)
            print(df.shape)
    """
    return table(_stats_row(raw, "team_id"), TEAM_STATS, return_as_pandas)


# -- a game's box score ---------------------------------------------------------------------------------------------


def _teams(raw: Any) -> Iterator[Row]:
    """Each side of the box, away first, with what its rows share."""
    game_id = at(raw, "boxscore.game_id") or at(raw, "game_id") or request_of(raw).get("game_id")
    for team in nodes(raw, "boxscore.teams"):
        yield {
            **team,
            "_game_id": game_id,
            "_shared": {
                "_game_id": game_id,
                "_team_id": team.get("id"),
                "_team": team.get("name"),
                "_home": team.get("side") == "home",
            },
        }


def _players(raw: Any, line: str) -> Iterator[Row]:
    """The players who have a ``hitting``, ``pitching`` or ``fielding`` line."""
    for team in _teams(raw):
        starters = {s.get("name") for s in nodes(team, "starters")}
        for player in nodes(team, "players"):
            if isinstance(player.get(line), dict):
                yield {**player, **team["_shared"], "_starter": player.get("name") in starters}


def _count(path: str) -> tuple[Callable[[Row], int], type[pl.Int64]]:
    """A count of a player's line; the feed leaves out the ones that are zero."""
    return (lambda row: at(row, path) or 0, INT)


def _order(row: Row) -> int | None:
    """The place in the batting order; the feed's 10 is a pitcher who does not bat, its 0 a player who did not play."""
    spot = str(row.get("spot") or "")
    return int(spot) if spot.isdigit() and 1 <= int(spot) <= 9 else None


def _outs(row: Row) -> int | None:
    """``"4.2"`` innings are 14 outs."""
    m = re.fullmatch(r"(\d+)(?:\.([012]))?", str(at(row, "pitching.ip") or ""))
    return int(m[1]) * 3 + int(m[2] or 0) if m else None


def _decision(row: Row) -> str | None:
    return next(
        (code for key, code in (("win", "W"), ("loss", "L"), ("save", "S")) if at(row, f"pitching.{key}")), None
    )


def _whole(path: str) -> Callable[[Row], int]:
    return lambda row: int(at(row, path) or 0)


_PA_PARTS = [_whole(f"hitting.{k}") for k in ("ab", "bb", "hbp", "sf", "sh")]
_TB_PARTS = [(_whole(f"hitting.{k}"), w) for k, w in (("h", 1), ("double", 1), ("triple", 2), ("hr", 3))]

_WHO = {
    "game_id": ("_game_id", STR),
    "team_id": ("_team_id", STR),
    "team": ("_team", STR),
    "is_home": ("_home", BOOL),
    "player_id": ("id", STR),
    "player": ("name", STR),
    "uniform": STR,
    "position": STR,
    "is_starter": ("_starter", BOOL),
}

LINE_SCORE = {
    "game_id": ("_game_id", STR),
    "team_id": ("id", STR),
    "team": ("name", STR),
    "is_home": (lambda row: row.get("side") == "home", BOOL),
    "record": STR,
    "runs_by_inning": (lambda row: [i.get("runs") for i in nodes(row, "line")], pl.List(pl.Int64)),
    "runs": ("totals.runs", INT),
    "hits": ("totals.hits", INT),
    "errors": ("totals.errors", INT),
    "left_on_base": ("totals.left_on_base", INT),
}

BATTING = {
    **_WHO,
    "batting_order": (_order, INT),
    "bats": STR,
    "plate_appearances": (lambda row: sum(part(row) for part in _PA_PARTS), INT),
    "at_bats": _count("hitting.ab"),
    "runs": _count("hitting.r"),
    "hits": _count("hitting.h"),
    "doubles": _count("hitting.double"),
    "triples": _count("hitting.triple"),
    "home_runs": _count("hitting.hr"),
    "total_bases": (lambda row: sum(part(row) * weight for part, weight in _TB_PARTS), INT),
    "rbi": _count("hitting.rbi"),
    "walks": _count("hitting.bb"),
    "intentional_walks": _count("hitting.ibb"),
    "strikeouts": _count("hitting.so"),
    "strikeouts_looking": _count("hitting.kl"),
    "hit_by_pitch": _count("hitting.hbp"),
    "sacrifice_hits": _count("hitting.sh"),
    "sacrifice_flies": _count("hitting.sf"),
    "stolen_bases": _count("hitting.sb"),
    "caught_stealing": _count("hitting.cs"),
    "picked_off": _count("hitting.picked"),
    "hit_into_double_plays": _count("hitting.hitdp"),
    "grounded_into_double_plays": _count("hitting.gdp"),
    "ground_outs": _count("hitting.ground"),
    "fly_outs": _count("hitting.fly"),
}

PITCHING = {
    **_WHO,
    "throws": STR,
    "decision": (_decision, STR),
    "innings_pitched": ("pitching.ip", STR),
    "outs_pitched": (_outs, INT),
    "batters_faced": _count("pitching.bf"),
    "at_bats": _count("pitching.ab"),
    "hits": _count("pitching.h"),
    "runs": _count("pitching.r"),
    "earned_runs": _count("pitching.er"),
    "walks": _count("pitching.bb"),
    "intentional_walks": _count("pitching.ibb"),
    "strikeouts": _count("pitching.so"),
    "strikeouts_looking": _count("pitching.kl"),
    "home_runs": _count("pitching.hr"),
    "doubles": _count("pitching.double"),
    "triples": _count("pitching.triple"),
    "hit_batters": _count("pitching.hbp"),
    "wild_pitches": _count("pitching.wp"),
    "balks": _count("pitching.bk"),
    "sacrifice_hits": _count("pitching.sha"),
    "sacrifice_flies": _count("pitching.sfa"),
    "pickoffs": _count("pitching.picked"),
    "ground_outs": _count("pitching.ground"),
    "fly_outs": _count("pitching.fly"),
    "pitches": _count("pitching.pitches"),
    "strikes": _count("pitching.strikes"),
    "is_complete_game": (lambda row: bool(at(row, "pitching.cg")), BOOL),
    "is_shutout": (lambda row: bool(at(row, "pitching.sho")), BOOL),
}

FIELDING = {
    **_WHO,
    "putouts": _count("fielding.po"),
    "assists": _count("fielding.a"),
    "errors": _count("fielding.e"),
    "double_plays": _count("fielding.indp"),
    "stolen_bases_allowed": _count("fielding.sba"),
    "caught_stealing": _count("fielding.csb"),
    "passed_balls": _count("fielding.pb"),
    "catcher_interference": _count("fielding.ci"),
}


def parse_wpbl_line_score(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team, away first.

    Args:
        raw: What ``wpbl_line_score()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_line_score
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_line_score

            df = parse_wpbl_line_score(wpbl_line_score(game_id="8alsgvzc90ypwphl", return_parsed=False))
            print(df.shape)
    """
    return table(_teams(raw), LINE_SCORE, return_as_pandas)


def parse_wpbl_batting(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player with a place in the batting order.

    Args:
        raw: What ``wpbl_batting()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_batting
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_batting

            df = parse_wpbl_batting(wpbl_batting(game_id="8alsgvzc90ypwphl", return_parsed=False))
            print(df.shape)
    """
    return table([p for p in _players(raw, "hitting") if _order(p)], BATTING, return_as_pandas)


def parse_wpbl_pitching(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pitcher.

    Args:
        raw: What ``wpbl_pitching()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_pitching
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_pitching

            df = parse_wpbl_pitching(wpbl_pitching(game_id="8alsgvzc90ypwphl", return_parsed=False))
            print(df.shape)
    """
    return table(_players(raw, "pitching"), PITCHING, return_as_pandas)


def parse_wpbl_fielding(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player who played.

    Args:
        raw: What ``wpbl_fielding()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_fielding
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_fielding

            df = parse_wpbl_fielding(wpbl_fielding(game_id="8alsgvzc90ypwphl", return_parsed=False))
            print(df.shape)
    """
    return table(_players(raw, "fielding"), FIELDING, return_as_pandas)


# -- plays and pitches ----------------------------------------------------------------------------------------------

#: What each pitch code means (the module docstring says how the two mislabelled ones were settled).
PITCHES = {
    "B": "ball",
    "K": "called_strike",
    "S": "swinging_strike",
    "F": "foul",
    "P": "in_play",
    "H": "hit_by_pitch",
}
# What the text says where the feed's own label is "unknown", the first match counting.
_UNLABELLED = (
    ("pickoff_attempt", r"\bpickoff attempt\b"),
    ("placed_runner", r"\bplaced on (?:first|second|third)\b"),
    ("pinch_hitter", r"\bpinch hit for\b"),
    ("pinch_runner", r"\bpinch ran for\b"),
    ("catcher_interference", r"\bon catcher's interference\b"),
    ("reached_on_error", r"\breached \w+ on an? (?:(?:\w+ )?error|dropped fly|muffed throw)\b"),
    ("dropped_foul", r"\bDropped foul ball\b"),
    ("infield_fly", r"\binfield fly\b"),
    ("balk", r"\bon a balk\b"),
    ("runner_advance", r"^[^;]+ (?:advanced to (?:second|third)|scored)\b"),
    ("substitution", r"(?: to (?:p|c|1b|2b|3b|ss|lf|cf|rf|dh)(?: for .+)?|^/ +for .+)\.?$"),
)


def _event(play: Row) -> str | None:
    label: str | None = play.get("event_type")
    if label != "unknown":
        return label
    text = str(play.get("narrative") or "").strip()
    return next((name for name, pattern in _UNLABELLED if re.search(pattern, text)), None)


def _runs(play: Row) -> int | None:
    runs = play.get("runs_scored")
    return runs + (play.get("event_type") == "home_run") if isinstance(runs, int) else None


def _scored(play: Row) -> bool | None:
    runs = _runs(play)
    scored: bool | None = play.get("is_scoring_play")
    return scored if runs is None else runs > 0


PLAY_BY_PLAY = {
    "game_id": ("_game_id", STR),
    "play": ("sequence", INT),
    "inning": INT,
    "half": STR,
    "batting_team_id": ("team_id", STR),
    "batting_team": ("_team", STR),
    "outs": INT,
    "runner_on_first": ("first_base", STR),
    "runner_on_second": ("second_base", STR),
    "runner_on_third": ("third_base", STR),
    "batter_id": ("_batter_id", STR),
    "batter": ("batter_name", STR),
    "pitcher_id": ("_pitcher_id", STR),
    "pitcher": ("pitcher_name", STR),
    "event_type": (_event, STR),
    "is_hit": BOOL,
    "is_scoring_play": (_scored, BOOL),
    "runs_scored": (_runs, INT),
    "balls": INT,
    "strikes": INT,
    "pitches": (lambda row: len(str(row.get("pitch_sequence") or "")), INT),
    "pitch_sequence": STR,
    "description": ("narrative", STR),
}

PITCH = {
    **{k: PLAY_BY_PLAY[k] for k in ("game_id", "play", "inning", "half", "batting_team_id", "outs")},
    **{k: PLAY_BY_PLAY[k] for k in ("batter_id", "batter", "pitcher_id", "pitcher")},
    "pitch_number": ("_number", INT),
    "balls": ("_balls", INT),
    "strikes": ("_strikes", INT),
    "pitch_code": ("_code", STR),
    "pitch_result": (lambda row: PITCHES.get(row["_code"]), STR),
    "is_strike": (lambda row: row["_code"] not in ("B", "H"), BOOL),
    "is_last_pitch": ("_last", BOOL),
}


def _plays(raw: Any) -> Iterator[Row]:
    """The plays, with the ids of the two players they name; a name two players of the game share gets none."""
    teams: dict[str, Any] = {}
    ids: dict[str, set[str]] = {}
    for team in _teams(raw):
        teams[str(team.get("id"))] = team.get("name")
        for player in nodes(team, "players"):
            if player.get("id") and player.get("name"):
                ids.setdefault(str(player["name"]), set()).add(str(player["id"]))
    known = {name: next(iter(found)) for name, found in ids.items() if len(found) == 1}
    game_id = at(raw, "boxscore.game_id") or request_of(raw).get("game_id")
    for play in nodes(raw, "boxscore.plays"):
        yield {
            **play,
            "_game_id": game_id,
            "_team": teams.get(str(play.get("team_id"))),
            "_batter_id": known.get(str(play.get("batter_name"))),
            "_pitcher_id": known.get(str(play.get("pitcher_name"))),
        }


def _pitch_rows(raw: Any) -> Iterator[Row]:
    for play in _plays(raw):
        codes = str(play.get("pitch_sequence") or "")
        balls = strikes = 0
        for number, code in enumerate(codes, 1):
            last = number == len(codes)
            yield {**play, "_number": number, "_balls": balls, "_strikes": strikes, "_code": code, "_last": last}
            balls += code == "B"
            strikes += code in "KS" or (code == "F" and strikes < 2)


def parse_wpbl_play_by_play(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per play in order.

    Args:
        raw: What ``wpbl_play_by_play()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_play_by_play
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_play_by_play

            df = parse_wpbl_play_by_play(wpbl_play_by_play(game_id="8alsgvzc90ypwphl", return_parsed=False))
            print(df.shape)
    """
    return table(_plays(raw), PLAY_BY_PLAY, return_as_pandas)


def parse_wpbl_pitches(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pitch in order.

    Args:
        raw: What ``wpbl_pitches()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.baseball.wpbl import wpbl_pitches
            from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_pitches

            df = parse_wpbl_pitches(wpbl_pitches(game_id="8alsgvzc90ypwphl", return_parsed=False))
            print(df.shape)
    """
    return table(_pitch_rows(raw), PITCH, return_as_pandas)
