"""Parsers for the LPGA and Epson Tour site API (``lpga_*``)."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable, Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import (
    BOOL,
    DATE,
    FLOAT,
    INT,
    INTS,
    STR,
    STRS,
    at,
    nodes,
    request_of,
    table,
    without,
)

__all__ = [
    "parse_lpga_past_winners",
    "parse_lpga_player",
    "parse_lpga_player_results",
    "parse_lpga_player_seasons",
    "parse_lpga_results",
    "parse_lpga_round_stats",
    "parse_lpga_schedule",
    "parse_lpga_scorecard",
    "parse_lpga_stat_tables",
    "parse_lpga_stat_tournaments",
    "parse_lpga_stats",
    "parse_lpga_tournament_info",
]

_MONEY = re.compile(r"\$?([\d,]+(?:\.\d+)?)\s*([KM]?)")
_MULTIPLE = {"": 1, "K": 1_000, "M": 1_000_000}
_DATES = re.compile(r"([A-Z][a-z]{2})\s+(\d+)(?:\s*-\s*(?:([A-Z][a-z]{2})\s+)?(\d+))?")
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
# Rank the API gives a value it does not rank.
_UNRANKED = (0, 99999)


def _dollars(path: str) -> Callable[[dict[str, Any]], Any]:
    """The amount printed at ``path`` in whole dollars: ``"$4,000,000"``, ``"$2.10 M"`` or ``"$250.00 K"``."""

    def value(row: dict[str, Any]) -> Any:
        text = at(row, path)
        amount = _MONEY.fullmatch(text.strip()) if isinstance(text, str) else None
        if amount is None:
            return text
        return round(float(amount[1].replace(",", "")) * _MULTIPLE[amount[2]])

    return value


def _to_par(path: str) -> Callable[[dict[str, Any]], Any]:
    """The score against par at ``path``, where the API prints even as ``"E"``."""

    def value(row: dict[str, Any]) -> Any:
        found = at(row, path)
        return 0 if found == "E" else found

    return value


def _made_of(path: str, part: int) -> Callable[[dict[str, Any]], str | None]:
    """One side of the ``"13/14"`` at ``path``: 0 is made, 1 is tried. ``"0/0"`` is a count nobody kept."""

    def value(row: dict[str, Any]) -> str | None:
        sides = str(at(row, path) or "").split("/")
        return sides[part] if len(sides) == 2 and sides[1] != "0" else None

    return value


def _iso(year: int, month: str, day: str) -> str | None:
    if month not in _MONTHS:
        return None
    try:
        return dt.date(year, _MONTHS.index(month) + 1, int(day)).isoformat()
    except ValueError:
        return None


def _dates(event: dict[str, Any]) -> tuple[str | None, str | None]:
    """First and last day of a schedule row, whose range names no year (``"Jan 29 - Feb  1"``)."""
    found = _DATES.fullmatch(str(event.get("dateRange") or "").strip())
    year = re.search(r"\d{4}$", str(event.get("month") or ""))
    if not found or not year:
        return None, None
    first, day, last, last_day = found.groups()
    last = last or first
    ends = int(year[0]) + (last in _MONTHS and first in _MONTHS and _MONTHS.index(last) < _MONTHS.index(first))
    return _iso(int(year[0]), first, day), _iso(ends, last, last_day or day)


SCHEDULE = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "tournament_code": ("tournamentCode", STR),
    "tournament": ("name", STR),
    "start_date": (lambda e: _dates(e)[0], DATE),
    "end_date": (lambda e: _dates(e)[1], DATE),
    "course": ("course", STR),
    "location": ("location", STR),
    "purse": (_dollars("purse"), INT),
    "points": ("points", FLOAT),
    "complete": ("isComplete", BOOL),
    "winners": (lambda e: [w.get("name") for w in nodes(e, "winners")], STRS),
    "winners_season": (lambda e: next((w.get("year") for w in nodes(e, "winners")), None), INT),
}

_PLAYER = {
    "player_id": ("_player.playerId", INT),
    "first_name": ("_player.firstName", STR),
    "last_name": ("_player.lastName", STR),
    "country": ("_player.countryAbbr", STR),
}

RESULTS = {
    "tour": ("_tour", STR),
    "season": ("_tournament.year", INT),
    "tournament_id": ("_tournament.tournamentId", INT),
    "tournament_code": ("_code", STR),
    "entry_id": ("entryId", INT),
    "position": ("position", STR),
    **_PLAYER,
    "amateur": ("_player.isAmateur", BOOL),
    "team_size": ("_size", INT),
    "round_scores": ("scores", INTS),
    "total": ("total", INT),
    "to_par": (_to_par("toPar"), INT),
    "prize_money": (_dollars("prizeMoney"), INT),
    "points": ("points", FLOAT),
    "has_scorecards": (lambda e: None if e.get("noScorecards") is None else not e["noScorecards"], BOOL),
    "profile": ("_player.profileLink.href", STR),
}

_ROUND = {
    "tour": ("_tour", STR),
    "tournament_id": ("_tournament_id", INT),
    "entry_id": ("_entry_id", INT),
    "player_id": ("player.playerId", INT),
    "first_name": ("player.firstName", STR),
    "last_name": ("player.lastName", STR),
    "round": ("roundNum", INT),
}

HOLES = {
    **_ROUND,
    "hole": ("_hole.holeNum", INT),
    "par": ("_par.par", INT),
    "yardage": (without("_par.yardage", 0), INT),
    "score": ("_hole.score", INT),
    "to_par": (_to_par("_hole.toPar"), INT),
    "result": ("_hole.toParName", STR),
}

ROUND_STATS = {
    **_ROUND,
    "score": ("totals.total", INT),
    "front_nine": ("totals.out", INT),
    "back_nine": ("totals.in", INT),
    "par": ("totals.parTotal", INT),
    "tournament_to_par": (_to_par("totals.toPar"), INT),
    "fairways_hit": (_made_of("roundStats.fairways", 0), INT),
    "fairways": (_made_of("roundStats.fairways", 1), INT),
    "greens_hit": (_made_of("roundStats.girs", 0), INT),
    "greens": (_made_of("roundStats.girs", 1), INT),
    "sand_saves": (_made_of("roundStats.sandSaves", 0), INT),
    "sand_save_chances": (_made_of("roundStats.sandSaves", 1), INT),
    "putts": (without("roundStats.putts", "0"), INT),
    "driving_distance": (without("roundStats.driveDist", "0", "0.0"), FLOAT),
}

TOURNAMENT_INFO = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "tournament_code": ("_code", STR),
    "par": ("Par", INT),
    "yardage": ("Yardage", INT),
    "points": ("points", FLOAT),
    "purse": (_dollars("Purse"), INT),
}

PAST_WINNERS = {
    "tour": ("_tour", STR),
    "tournament_code": ("_code", STR),
    "season": ("year", INT),
    **_PLAYER,
    "total": (without("totalStrokes", "0"), INT),
    "to_par": (lambda e: None if e.get("totalStrokes") == "0" else _to_par("toPar")(e), INT),
    "prize_money": (_dollars("earnings"), INT),
    "profile": ("_player.profileUrl", STR),
}

STAT_TOURNAMENTS = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "tournament_id": ("value", INT),
    "tournament": ("text", STR),
}

STAT_TABLES = {
    "tour": ("_tour", STR),
    "table_id": ("id", STR),
    "table": ("name", STR),
    "description": ("description", STR),
    "by_tournament": ("allowTournamentFilter", BOOL),
    "first_season": ("_first", INT),
    "last_season": ("_last", INT),
}

STATS = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "tournament_id": ("_tournament_id", INT),
    "table": ("_table", STR),
    "table_rank": ("_table_rank", INT),
    **_PLAYER,
    "statistic": ("fieldName", STR),
    "statistic_name": ("name", STR),
    "value": ("value", FLOAT),
    "display_value": ("valueFormat", STR),
    "rank": ("_rank", INT),
    "previous_rank": (without("previousRank", *_UNRANKED), INT),
    "profile": ("_player.profileLink.href", STR),
}

PLAYER_SEASONS = {"tour": ("_tour", STR), "player_id": ("_player_id", INT), "season": INT}

PLAYER_RESULTS = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "player_id": ("_player_id", INT),
    "tournament_id": ("_tournament.tournamentId", INT),
    "tournament": ("_tournament.name", STR),
    "start_date": ("_tournament.startDate", DATE),
    "position": ("Pos", STR),
    "round_scores": ("_scores", INTS),
    "total": (without("Total", 0), INT),
    "to_par": ("To Par", INT),
    "prize_money": ("Official Money", INT),
    "points": ("points", FLOAT),
}

PLAYER = {
    "tour": ("_tour", STR),
    "player_id": ("playerId", INT),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "pronunciation": STR,
    "age": (without("age", 0), INT),
    "country": ("countryAbbr", STR),
    "country_name": ("country", STR),
    "rookie_season": (without("rookieYear", 0), INT),
    "season_joined": (without("yearJoined", 0), INT),
    "rookie": ("isRookie", BOOL),
    "amateur": ("isAmateur", BOOL),
    "inactive": BOOL,
}


def _stamps(raw: Any) -> dict[str, Any]:
    """What every row carries from the request."""
    asked = request_of(raw)
    return {
        "_tour": asked.get("tour"),
        "_season": asked.get("year"),
        "_code": asked.get("code") or asked.get("tournamentCode"),
        "_tournament_id": asked.get("tournamentId"),
        "_entry_id": asked.get("entryId"),
        "_player_id": asked.get("playerId"),
    }


def _by_heading(raw: Any) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    """Each row of a table whose cells carry no key, as (its cells by column heading, its first cell)."""
    headings = [c.get("text") for c in nodes(raw, "result.columns")]
    # The points column is named after the tour's race.
    names = ["points" if str(h).endswith(" Points") else str(h) for h in headings]
    for row in nodes(raw, "result.rows"):
        cells = nodes(row, "fields")
        if len(cells) == len(names):
            yield dict(zip(names, cells, strict=True)), cells[0]


def parse_lpga_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tournament of a season (``lpga_schedule``).

    Args:
        raw: What ``lpga_schedule()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_schedule
            from sportsdataverse.golf.lpga_parsers import parse_lpga_schedule

            df = parse_lpga_schedule(lpga_schedule(season=2026, return_parsed=False))
            print(df.shape)
    """
    stamps = _stamps(raw)
    events = [{**e, **stamps} for m in nodes(raw, "result.months") for e in nodes(m, "list")]
    return table(events, SCHEDULE, return_as_pandas)


def parse_lpga_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of a tournament (``lpga_results``); partners in a team event share an entry.

    Args:
        raw: What ``lpga_results()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_results
            from sportsdataverse.golf.lpga_parsers import parse_lpga_results

            df = parse_lpga_results(lpga_results(season=2026, tournament_code="CMET", return_parsed=False))
            print(df.shape)
    """
    shared = {**_stamps(raw), "_tournament": at(raw, "result.tournament")}
    rows = []
    for entry in nodes(raw, "result.entries"):
        players = nodes(entry, "players") or nodes(entry, "player")
        rows += [{**entry, **shared, "_player": p, "_size": len(players)} for p in players]
    return table(rows, RESULTS, return_as_pandas)


def parse_lpga_scorecard(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per hole an entry played (``lpga_scorecard``).

    Args:
        raw: What ``lpga_scorecard()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_scorecard
            from sportsdataverse.golf.lpga_parsers import parse_lpga_scorecard

            df = parse_lpga_scorecard(lpga_scorecard(entry_id=208960, tournament_id=2026077, return_parsed=False))
            print(df.shape)
    """
    rows = []
    for card in nodes(raw, "result.scorecards"):
        pars = {str(h.get("label")): h for h in nodes(card, "holes")}
        shared = {**card, **_stamps(raw)}
        rows += [{**shared, "_hole": s, "_par": pars.get(str(s.get("holeNum")))} for s in nodes(card, "scores")]
    return table(rows, HOLES, return_as_pandas)


def parse_lpga_round_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per round an entry played (``lpga_round_stats``).

    Args:
        raw: What ``lpga_round_stats()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_round_stats
            from sportsdataverse.golf.lpga_parsers import parse_lpga_round_stats

            df = parse_lpga_round_stats(lpga_round_stats(entry_id=208960, tournament_id=2026077, return_parsed=False))
            print(df.shape)
    """
    return table([{**c, **_stamps(raw)} for c in nodes(raw, "result.scorecards")], ROUND_STATS, return_as_pandas)


def parse_lpga_tournament_info(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row with a tournament's par, yardage, points and purse (``lpga_tournament_info``).

    Args:
        raw: What ``lpga_tournament_info()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_tournament_info
            from sportsdataverse.golf.lpga_parsers import parse_lpga_tournament_info

            raw = lpga_tournament_info(season=2026, tournament_code="CMET", return_parsed=False)
            df = parse_lpga_tournament_info(raw)
            print(df.shape)
    """
    rows = [
        {**{name: cell.get("valueFormat") for name, cell in cells.items()}, **_stamps(raw)}
        for cells, _ in _by_heading(raw)
    ]
    return table(rows, TOURNAMENT_INFO, return_as_pandas)


def parse_lpga_past_winners(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per champion of a tournament, latest edition first (``lpga_past_winners``).

    Args:
        raw: What ``lpga_past_winners()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_past_winners
            from sportsdataverse.golf.lpga_parsers import parse_lpga_past_winners

            df = parse_lpga_past_winners(lpga_past_winners(count=10, tournament_code="CMET", return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**edition, **_stamps(raw), "_player": player}
        for edition in nodes(raw, "result")
        for player in nodes(edition, "players") or nodes(edition, "player")
    ]
    return table(rows, PAST_WINNERS, return_as_pandas)


def parse_lpga_stat_tournaments(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tournament with statistic tables of its own (``lpga_stat_tournaments``).

    Args:
        raw: What ``lpga_stat_tournaments()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_stat_tournaments
            from sportsdataverse.golf.lpga_parsers import parse_lpga_stat_tournaments

            df = parse_lpga_stat_tournaments(lpga_stat_tournaments(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table([{**t, **_stamps(raw)} for t in nodes(raw, "result")], STAT_TOURNAMENTS, return_as_pandas)


def _selectors(node: Any) -> Iterator[dict[str, Any]]:
    """Every statistics selector on a site page, wherever its layout puts it."""
    if isinstance(node, dict):
        if isinstance(node.get("selector"), dict):
            yield node["selector"]
        node = list(node.values())
    if isinstance(node, list):
        for child in node:
            yield from _selectors(child)


def parse_lpga_stat_tables(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per statistic table of a section, with the id ``lpga_stats`` takes (``lpga_stat_tables``).

    Args:
        raw: What ``lpga_stat_tables()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_stat_tables
            from sportsdataverse.golf.lpga_parsers import parse_lpga_stat_tables

            df = parse_lpga_stat_tables(lpga_stat_tables(section="scoring", return_parsed=False))
            print(df.shape)
    """
    rows = []
    for selector in _selectors(at(raw, "placeholders")):
        years = [y for y in selector.get("years") or [] if isinstance(y, int)]
        span = {"_first": min(years, default=None), "_last": max(years, default=None)}
        rows += [{**t, **span, **_stamps(raw)} for t in nodes(selector, "list")]
    return table(rows, STAT_TABLES, return_as_pandas)


def _rank(cell: dict[str, Any]) -> Any:
    """A value's rank: its own rank cell's value, else the rank printed on it."""
    found = at(cell, "rankField.value") or cell.get("currentRank")
    return None if found in _UNRANKED else found


def parse_lpga_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player and statistic of a table (``lpga_stats``).

    Args:
        raw: What ``lpga_stats()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_stats
            from sportsdataverse.golf.lpga_parsers import parse_lpga_stats

            raw = lpga_stats(season=2026, table_id="299e3094-a7ec-40a9-8ace-7b2721af6e02", return_parsed=False)
            df = parse_lpga_stats(raw)
            print(df.shape)
    """
    shared = {**_stamps(raw), "_table": at(raw, "result.title")}
    rows = []
    for row in nodes(raw, "result.rows"):
        cells = nodes(row, "fields")
        shared["_player"] = next((c.get("player") for c in cells if c.get("isPlayer")), None)
        shared["_table_rank"] = next((c.get("value") for c in cells if c.get("isRankField")), None)
        values = [c for c in cells if not c.get("isPlayer") and not c.get("isRankField")]
        rows += [{**c, **shared, "_rank": _rank(c)} for c in values]
    return table(rows, STATS, return_as_pandas)


def parse_lpga_player_seasons(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per season a player has results for (``lpga_player_seasons``).

    Args:
        raw: What ``lpga_player_seasons()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_player_seasons
            from sportsdataverse.golf.lpga_parsers import parse_lpga_player_seasons

            df = parse_lpga_player_seasons(lpga_player_seasons(player_id=99069, return_parsed=False))
            print(df.shape)
    """
    seasons = at(raw, "result")
    rows = [{**_stamps(raw), "season": s} for s in (seasons if isinstance(seasons, list) else [])]
    return table(rows, PLAYER_SEASONS, return_as_pandas)


def parse_lpga_player_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tournament a player entered in a season (``lpga_player_results``).

    Args:
        raw: What ``lpga_player_results()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_player_results
            from sportsdataverse.golf.lpga_parsers import parse_lpga_player_results

            df = parse_lpga_player_results(lpga_player_results(player_id=99069, season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = []
    for cells, first in _by_heading(raw):
        row = {name: None if cell.get("isNull") else cell.get("value") for name, cell in cells.items()}
        # A round not played is 0 with a printed "-".
        rounds = [v for name, v in row.items() if re.fullmatch(r"R\d", name) and v]
        rows.append({**row, **_stamps(raw), "_tournament": first.get("tournament"), "_scores": rounds})
    return table(rows, PLAYER_RESULTS, return_as_pandas)


def parse_lpga_player(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row with a player's profile (``lpga_player``).

    Args:
        raw: What ``lpga_player()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import lpga_player
            from sportsdataverse.golf.lpga_parsers import parse_lpga_player

            df = parse_lpga_player(lpga_player(profile="/athletes/jeeno-thitikul/99069/overview", return_parsed=False))
            print(df.shape)
    """
    rows = [{**p, **_stamps(raw)} for p in nodes(raw, "contextItem") if p.get("playerId")]
    return table(rows, PLAYER, return_as_pandas)
