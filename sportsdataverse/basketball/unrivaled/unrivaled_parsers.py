"""Parsers for Unrivaled's site pages (``unrivaled_*``)."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable, Iterator
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, UTC, at, nodes, request_of, table
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__ = [
    "parse_unrivaled_box_score",
    "parse_unrivaled_game_summary",
    "parse_unrivaled_play_by_play",
    "parse_unrivaled_player_games",
    "parse_unrivaled_player_stats",
    "parse_unrivaled_players",
    "parse_unrivaled_schedule",
    "parse_unrivaled_standings",
    "parse_unrivaled_team_stats",
]

_GAME = re.compile(r"/game/([^/?#]+)")
_PLAYED = re.compile(r"(.+) (\d+), (.+) (\d+), final\b.*")
_COMING = re.compile(r"(.+) vs (.+), (\d+):(\d+) ([AP]M) ([CEMP]T)")
_ZONES = {
    "ET": ZoneInfo("America/New_York"),
    "CT": ZoneInfo("America/Chicago"),
    "MT": ZoneInfo("America/Denver"),
    "PT": ZoneInfo("America/Los_Angeles"),
}
# Texts a night's card puts before its venue when its heading names the event instead.
_BILLED = frozenset({"Tour stop", "Playoffs"})


def _pair(column: str, part: int) -> Callable[[dict[str, Any]], str | None]:
    """One side of the ``"6-12"`` in ``column``: 0 is made, 1 is tried."""

    def value(row: dict[str, Any]) -> str | None:
        sides = str(row.get(column) or "").split("-")
        return sides[part] if len(sides) == 2 else None

    return value


_LINE = {
    "minutes": ("MIN", FLOAT),
    "points": ("PTS", INT),
    "field_goals_made": (_pair("FG", 0), INT),
    "field_goals_attempted": (_pair("FG", 1), INT),
    "three_pointers_made": (_pair("3PT", 0), INT),
    "three_pointers_attempted": (_pair("3PT", 1), INT),
    "free_throws_made": (_pair("FT", 0), INT),
    "free_throws_attempted": (_pair("FT", 1), INT),
    "rebounds": ("REB", INT),
    "offensive_rebounds": ("OREB", INT),
    "defensive_rebounds": ("DREB", INT),
    "assists": ("AST", INT),
    "steals": ("STL", INT),
    "blocks": ("BLK", INT),
    "turnovers": ("TO", INT),
    "fouls": ("PF", INT),
}

SCHEDULE = {
    "season": ("_season", INT),
    "game_id": STR,
    "game_date": ("date", DATE),
    "start_time": UTC,
    "event": STR,
    "venue": STR,
    "playoffs": BOOL,
    "away_team": STR,
    "away_score": INT,
    "home_team": STR,
    "home_score": INT,
    "final": BOOL,
}

PLAYER_STATS = {
    "season": ("_season", INT),
    "player_id": ("id", STR),
    "player": ("name", STR),
    "team": (lambda p: _club(p.get("teamLogo")), STR),
    "games": ("gamesPlayed", INT),
    "seconds_played": ("totalSeconds", INT),
    **{
        name: (f"stats.{key}.value", FLOAT)
        for name, key in {
            "minutes": "MIN",
            "points": "PTS",
            "field_goals_made": "FGM",
            "field_goals_attempted": "FGA",
            "field_goal_pct": "FG%",
            "three_pointers_made": "3PM",
            "three_pointers_attempted": "3PA",
            "three_point_pct": "3P%",
            "free_throws_made": "FTM",
            "free_throws_attempted": "FTA",
            "free_throw_pct": "FT%",
            "offensive_rebounds": "OR",
            "defensive_rebounds": "DR",
            "rebounds": "REB",
            "assists": "AST",
            "steals": "STL",
            "blocks": "BLK",
            "turnovers": "TO",
            "fouls": "PF",
        }.items()
    },
}

TEAM_STATS = {
    "season": ("_season", INT),
    "team_id": ("id", STR),
    "team": ("name", STR),
    "games": ("gamesPlayed", INT),
    **{
        name: (f"stats.{key}.value", FLOAT)
        for name, key in {
            "points": "points",
            "offensive_rebounds": "offRebounds",
            "defensive_rebounds": "defRebounds",
            "rebounds": "rebounds",
            "assists": "assists",
            "steals": "steals",
            "blocks": "blocks",
            "turnovers": "turnovers",
            "fouls": "fouls",
        }.items()
    },
}

PLAYERS = {
    "player_id": ("id", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "position": STR,
    "height": STR,
    "jersey": ("jerseyNumber", STR),
    "team": ("team.name", STR),
    "on_roster": (lambda p: None if at(p, "team.kind") is None else at(p, "team.kind") == "club", BOOL),
}

STANDINGS = {
    "season": ("_season", INT),
    "rank": INT,
    "team": STR,
    "wins": ("W", INT),
    "losses": ("L", INT),
    "win_pct": ("PCT", FLOAT),
    "games_back": ("GB", FLOAT),
    "points_for": ("PF", INT),
    "points_against": ("PA", INT),
    "point_differential": ("DIFF", INT),
    "streak": ("STRK", STR),
    "clinched_playoffs": BOOL,
    "eliminated": BOOL,
}

BOX_SCORE = {
    "game_id": ("_game_id", STR),
    "team": ("_title", STR),
    "player_id": STR,
    "player": STR,
    "jersey": STR,
    "starter": BOOL,
    "played": BOOL,
    **_LINE,
    "plus_minus": ("+/-", INT),
}

PLAY_BY_PLAY = {
    "game_id": ("_game_id", STR),
    "play": INT,
    "quarter": INT,
    "clock": ("TIME", STR),
    "clock_counts_up": BOOL,
    "team": STR,
    "text": STR,
    "away_score": (_pair("SCORE", 0), INT),
    "home_score": (_pair("SCORE", 1), INT),
}

GAME_SUMMARY = {
    "game_id": ("_game_id", STR),
    "team": STR,
    "home": BOOL,
    "quarter_1": ("1", INT),
    "quarter_2": ("2", INT),
    "quarter_3": ("3", INT),
    "quarter_4": ("4", INT),
    "points": ("T", INT),
    "field_goals_made": (_pair("FG", 0), INT),
    "field_goals_attempted": (_pair("FG", 1), INT),
    "field_goal_pct": ("Field Goal %", FLOAT),
    "three_pointers_made": ("3PT", INT),
    "three_point_pct": ("Three Point %", FLOAT),
    "free_throws_made": (_pair("FT", 0), INT),
    "free_throws_attempted": (_pair("FT", 1), INT),
    "free_throw_pct": ("Free Throw %", FLOAT),
    "rebounds": ("Rebounds", INT),
    "offensive_rebounds": ("Offensive Rebounds", INT),
    "defensive_rebounds": ("Defensive Rebounds", INT),
    "assists": ("Assists", INT),
    "steals": ("Steals", INT),
    "blocks": ("Blocks", INT),
    "turnovers": ("Turnovers", INT),
    "fouls": ("Fouls", INT),
}

PLAYER_GAMES = {
    "season": ("_season", INT),
    "player_id": STR,
    "game_id": STR,
    "game_date": DATE,
    "away_team": STR,
    "home_team": STR,
    **_LINE,
}


def _club(logo: Any) -> str | None:
    """The club a logo file belongs to: ``teams/lunar-owls/images/...`` is ``"Lunar Owls"``."""
    found = re.match(r"teams/([a-z-]+)/", str(logo))
    return found[1].replace("-", " ").title() if found else None


def _names(row: dict[str, Any]) -> list[str]:
    """The clubs whose logos a table row shows, in order."""
    return [str(i).removesuffix(" Logo") for i in row.get("images") or []]


def _game_id(link: Any) -> str | None:
    found = _GAME.search(str(link))
    return found[1] if found else None


def _player_id(link: Any) -> str | None:
    """The id that ends a player link (``/player/monique-billings-3i2p8x364hv1``)."""
    return str(link).rsplit("-", 1)[-1] if link else None


def _rows(raw: Any, title: str = "") -> Iterator[dict[str, Any]]:
    """Every row of the tables whose title ends with ``title``, its cells keyed by column heading."""
    for found in nodes(raw, "tables"):
        heading = str(found.get("title") or "")
        if not heading.endswith(title):
            continue
        year = re.match(r"\d{4}", heading)
        for row in nodes(found, "rows"):
            # A short row (a player who sat out, a team line without a plus-minus) lacks its last cells.
            cells = dict(zip(found.get("columns") or [], row.get("cells") or [], strict=False))
            yield {**cells, "_title": heading, "_season": year[0] if year else None, "_row": row}


def _start(day: Any, hour: str, minute: str, half: str, zone: str) -> dt.datetime | None:
    try:
        date = dt.date.fromisoformat(str(day))
    except ValueError:
        return None
    clock = dt.time(int(hour) % 12 + 12 * (half == "PM"), int(minute))
    return dt.datetime.combine(date, clock, _ZONES[zone]).astimezone(dt.timezone.utc)


def _matchup(label: str, day: Any) -> dict[str, Any] | None:
    """The clubs, and the score or the start, of one game link's label."""
    played = _PLAYED.fullmatch(label)
    if played:
        away, away_score, home, home_score = played.groups()
        return {
            "away_team": away,
            "away_score": away_score,
            "home_team": home,
            "home_score": home_score,
            "final": True,
        }
    coming = _COMING.fullmatch(label)
    if coming:
        away, home, *clock = coming.groups()
        return {"away_team": away, "home_team": home, "final": False, "start_time": _start(day, *clock)}
    return None


def _night(card: dict[str, Any]) -> dict[str, Any]:
    """What every game on a night's card shares."""
    texts, title = card.get("texts") or [], card.get("title")
    billed = next((i for i, text in enumerate(texts) if text in _BILLED), None)
    if billed is None or billed + 1 >= len(texts):
        return {"event": None, "venue": title, "playoffs": False}
    return {"event": title, "venue": texts[billed + 1], "playoffs": texts[billed] == "Playoffs"}


def parse_unrivaled_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game of a season (``unrivaled_schedule``).

    Args:
        raw: What ``unrivaled_schedule()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_schedule
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_schedule

            df = parse_unrivaled_schedule(unrivaled_schedule(season=2026, return_parsed=False))
            print(df.shape)
    """
    season = request_of(raw).get("season")
    rows = []
    for card in nodes(raw, "articles"):
        for link in nodes(card, "links"):
            game_id = _game_id(link.get("href"))
            game = _matchup(str(link.get("label")), card.get("date")) if game_id else None
            if game:
                rows.append({**game, **_night(card), "game_id": game_id, "date": card.get("date"), "_season": season})
    return table(rows, SCHEDULE, return_as_pandas)


def parse_unrivaled_player_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player with the season's averages (``unrivaled_player_stats``).

    Args:
        raw: What ``unrivaled_player_stats()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_player_stats
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_player_stats

            df = parse_unrivaled_player_stats(unrivaled_player_stats(season=2026, return_parsed=False))
            print(df.shape)
    """
    season = request_of(raw).get("season")
    return table([{**p, "_season": season} for p in nodes(raw, "playerStats")], PLAYER_STATS, return_as_pandas)


def parse_unrivaled_team_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club with the season's averages (``unrivaled_team_stats``).

    Args:
        raw: What ``unrivaled_team_stats()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_team_stats
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_team_stats

            df = parse_unrivaled_team_stats(unrivaled_team_stats(season=2026, return_parsed=False))
            print(df.shape)
    """
    season = request_of(raw).get("season")
    return table([{**t, "_season": season} for t in nodes(raw, "rows")], TEAM_STATS, return_as_pandas)


def parse_unrivaled_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of the current season (``unrivaled_players``).

    Args:
        raw: What ``unrivaled_players()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_players
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_players

            df = parse_unrivaled_players(unrivaled_players(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "players"), PLAYERS, return_as_pandas)


def parse_unrivaled_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club (``unrivaled_standings``). The site shows one season whatever it is asked for: another is refused.

    Args:
        raw: What ``unrivaled_standings()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_standings
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_standings

            df = parse_unrivaled_standings(unrivaled_standings(season=2026, return_parsed=False))
            print(df.shape)
    """
    rows, asked = [], request_of(raw).get("season")
    for row in _rows(raw, "Standings"):
        if asked and not row["_season"]:
            raise AssetFetchError(f"the site does not say of which season its standings are, {asked} was asked for")
        if asked and str(asked) != row["_season"]:
            raise NoDataError(f"the site shows the standings of {row['_season']} only, not of {asked}")
        # "1 PhantomX": rank, club, and X for a clinched place or E for a club that is out.
        printed = str(row.get("TEAM"))
        team = next(iter(_names(row["_row"])), "")
        mark = printed.rpartition(team)[2] if team else ""
        rows.append(
            {
                **row,
                "rank": printed.split(" ")[0],
                "team": team,
                "clinched_playoffs": mark == "X",
                "eliminated": mark == "E",
            }
        )
    if asked and not rows:
        raise AssetFetchError(f"the page has no standings table with clubs, {asked} was asked for")
    return table(rows, STANDINGS, return_as_pandas)


def parse_unrivaled_box_score(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of a game, both clubs (``unrivaled_box_score``).

    Args:
        raw: What ``unrivaled_box_score()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_box_score
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_box_score

            df = parse_unrivaled_box_score(unrivaled_box_score(game_id="0ovi1o3gceaf", return_parsed=False))
            print(df.shape)
    """
    rows = []
    for row in _rows(raw):
        link = row["_row"].get("href")
        if not link:  # the club's totals and shooting percentages
            continue
        name = re.fullmatch(r"(S )?(.*?)(?: #(\w+))?", str(row.get("PLAYERS")))
        assert name is not None  # every part is optional
        played = row.get("MIN") != "DNP"
        rows.append(
            {
                **(row if played else {**row, "MIN": None}),
                "_game_id": request_of(raw).get("game_id"),
                "player_id": _player_id(link),
                "player": name[2],
                "jersey": name[3],
                "starter": bool(name[1]),
                "played": played,
            }
        )
    return table(rows, BOX_SCORE, return_as_pandas)


def parse_unrivaled_play_by_play(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per play of a game, in order (``unrivaled_play_by_play``).

    Args:
        raw: What ``unrivaled_play_by_play()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_play_by_play
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_play_by_play

            df = parse_unrivaled_play_by_play(unrivaled_play_by_play(game_id="0ovi1o3gceaf", return_parsed=False))
            print(df.shape)
    """
    rows = []
    for number, row in enumerate(_rows(raw), start=1):
        quarter = re.fullmatch(r"Q(\d) (.*)", str(row.get("PLAY")))
        rows.append(
            {
                **row,
                "_game_id": request_of(raw).get("game_id"),
                "play": number,
                "quarter": quarter[1] if quarter else None,
                "clock_counts_up": str(row.get("TIME")).startswith("+"),
                "team": next(iter(_names(row["_row"])), None),
                "text": quarter[2] if quarter else row.get("PLAY"),
            }
        )
    return table(rows, PLAY_BY_PLAY, return_as_pandas)


def parse_unrivaled_game_summary(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club of a game (``unrivaled_game_summary``).

    Args:
        raw: What ``unrivaled_game_summary()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_game_summary
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_game_summary

            df = parse_unrivaled_game_summary(unrivaled_game_summary(game_id="0ovi1o3gceaf", return_parsed=False))
            print(df.shape)
    """
    clubs = list(_rows(raw, "Score by Period"))
    statistics = [
        r.get("cells") or [] for t in nodes(raw, "tables") if t.get("title") == "Team Stats" for r in nodes(t, "rows")
    ]
    rows = []
    for side, club in enumerate(clubs, start=1):
        line = {cells[0]: cells[side] for cells in statistics if len(cells) == len(clubs) + 1}
        shared = {"_game_id": request_of(raw).get("game_id"), "team": club.get(""), "home": side == 2}
        rows.append({**club, **line, **shared})
    return table(rows, GAME_SUMMARY, return_as_pandas)


def _printed_date(text: Any) -> str | None:
    """``"Feb 27, 2026"`` as an ISO date."""
    try:
        return dt.datetime.strptime(str(text), "%b %d, %Y").date().isoformat()
    except ValueError:
        return None


def parse_unrivaled_player_games(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game a player appeared in (``unrivaled_player_games``).

    Args:
        raw: What ``unrivaled_player_games()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.basketball.unrivaled import unrivaled_player_games
            from sportsdataverse.basketball.unrivaled.unrivaled_parsers import parse_unrivaled_player_games

            raw = unrivaled_player_games(player="monique-billings-3i2p8x364hv1", season=2026, return_parsed=False)
            df = parse_unrivaled_player_games(raw)
            print(df.shape)
    """
    rows = []
    for row in _rows(raw, "Box Scores"):
        away, home = [*_names(row["_row"]), None, None][:2]
        rows.append(
            {
                **row,
                "player_id": _player_id(request_of(raw).get("player")),
                "game_id": _game_id(row["_row"].get("href")),
                "game_date": _printed_date(row.get("DATE")),
                "away_team": away,
                "home_team": home,
            }
        )
    return table(rows, PLAYER_GAMES, return_as_pandas)
