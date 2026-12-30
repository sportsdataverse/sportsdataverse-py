"""Parsers for the Ladies European Tour's data files (``let_*``)."""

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
    LOCAL,
    STR,
    at,
    nodes,
    request_of,
    table,
    without,
)

__all__ = [
    "parse_let_hole_scores",
    "parse_let_leaderboard",
    "parse_let_player_events",
    "parse_let_player_standings",
    "parse_let_player_statistics",
    "parse_let_players",
    "parse_let_prize_money",
    "parse_let_results",
    "parse_let_schedule",
    "parse_let_standings",
    "parse_let_statistics",
    "parse_let_tables",
    "parse_let_tee_times",
]

_Row = dict[str, Any]
# No tournament has had more rounds; the files have a field for each.
_ROUNDS = range(1, 7)
# The marks a purse is written with. A bare "$" stays: it has stood for more than one dollar.
_CURRENCIES = {"US$": "USD", "USD $": "USD", "AU$": "AUD", "AUD $": "AUD", "€": "EUR", "£": "GBP", "R": "ZAR"}
_PURSE = re.compile(r"(\D*?)\s*(\d{1,3}(?:[.,]\d{3})*)")


def _text(row: _Row, path: str) -> str:
    return str(at(row, path) or "").strip()


def _date(path: str) -> Callable[[_Row], dt.date | None]:
    """The date written ``26/11/26``."""

    def read(row: _Row) -> dt.date | None:
        text = _text(row, path)
        return dt.datetime.strptime(text, "%d/%m/%y").date() if text not in ("", "TBC") else None

    return read


def _year(path: str) -> Callable[[_Row], str | None]:
    """The year of a date whose day and month may be unknown: ``99/99/2018``, or ``/  /`` for no date."""

    def read(row: _Row) -> str | None:
        found = re.search(r"/((?:19|20)\d\d)$", _text(row, path))
        return found[1] if found else None

    return read


def _to_par(path: str) -> Callable[[_Row], str | None]:
    """Strokes against par: ``Par`` is 0, and a word such as ``WDN`` is no score."""

    def read(row: _Row) -> str | None:
        text = _text(row, path)
        return None if text.isalpha() and text != "Par" else "0" if text == "Par" else text

    return read


def _score(path: str) -> Callable[[_Row], str | None]:
    """Strokes, null where the file has a word (``RTD``) or ``*`` for a round that was not finished."""

    def read(row: _Row) -> str | None:
        text = _text(row, path)
        return None if text.isalpha() or text == "*" else text

    return read


def _status(row: _Row) -> str | None:
    """The word in place of a score: ``WDN`` withdrew, ``RTD`` retired."""
    text = _text(row, "score")
    return text if text.isalpha() else None


def _position(path: str) -> Callable[[_Row], str]:
    """The place in ``8=``."""
    return lambda row: _text(row, path).rstrip("=")


def _tied(path: str) -> Callable[[_Row], bool | None]:
    return lambda row: _text(row, path).endswith("=") if _text(row, path) else None


def _rounds(name: str) -> Callable[[_Row], list[Any]]:
    """The finished rounds' scores, in the fields ``name`` makes for rounds 1 to 6."""
    return lambda row: [v for n in _ROUNDS if (v := _score(name.format(n))(row))]


def _rounds_to_par(row: _Row) -> list[Any]:
    """To par of the rounds that have a score. A round that was not played says ``Par`` too."""
    return [_to_par(f"vspar_R{n}")(row) for n in _ROUNDS if _score(f"score_R{n}")(row)]


def _holes(path: str) -> Callable[[_Row], list[str]]:
    """The values of ``5,3,4,``."""
    return lambda row: [v for v in _text(row, path).split(",") if v.strip()]


def _currency(path: str) -> Callable[[_Row], str | None]:
    """The currency of a purse written ``US$5,000,000``."""

    def read(row: _Row) -> str | None:
        mark = re.split(r"\s*\d", _text(row, path), maxsplit=1)[0]
        return _CURRENCIES.get(mark, mark) or None

    return read


def _purse(path: str) -> Callable[[_Row], str]:
    """The amount of a purse. The separator is a comma, once a point; ``$1,300.00`` is no amount and is refused."""

    def read(row: _Row) -> str:
        text = _text(row, path)
        found = _PURSE.fullmatch(text)
        return re.sub(r"[.,]", "", found[2]) if found else text

    return read


def _amateur(row: _Row) -> bool | None:
    return {"Am": True, "Pro": False}.get(_text(row, "pro_ind"))


def _hole_par(row: _Row) -> int | None:
    """Score less to par: ``course_par`` holds one course, and a tournament may be played on two."""
    return int(row["_hole_scores"]) - int(row["_hole_vspars"]) if row["_hole_vspars"] else None


def _tee_time(row: _Row) -> str | None:
    day, time = _date("_file.draw_date")(row), _text(row, "time")
    return f"{day}T{time:0>5}" if day and time else None


def _winnings(row: _Row) -> str | None:
    """Prize money; an amateur's is the word ``Amateur``."""
    text = _text(row, "winnings")
    return None if text == "Amateur" else text


def _with(raw: Any, rows: list[_Row]) -> list[_Row]:
    """Each row with the request and the file it came from."""
    return [{**row, "_asked": request_of(raw), "_file": raw} for row in rows]


_SEASON = {"season": ("_asked.season", INT)}
_EVENT = {**_SEASON, "event_id": ("_asked.event", STR), "event": ("_file.full_name", STR)}
_NAME = {
    "player": ("playing_name", STR),
    "first_name": ("forename", STR),
    "last_name": ("surname", STR),
    "country": ("nationality", STR),
}

SCHEDULE = {
    **_SEASON,
    "event_id": ("code", STR),
    "event": ("full_name", STR),
    "event_type": ("class_name", STR),
    "start_date": (_date("start_date"), DATE),
    "end_date": (_date("end_date"), DATE),
    "rounds": ("num_of_rounds", INT),
    "rounds_played": INT,
    "field_size": INT,
    "major": BOOL,
    "match_play": BOOL,
    "canceled": ("cancelled", BOOL),
    "final": ("ts_final_result", BOOL),
    "course": STR,
    "city": ("course_city", STR),
    "country": ("course_country", STR),
    "latitude": (without("course_gps_lat", "0.0000"), FLOAT),
    "longitude": (without("course_gps_long", "0.0000"), FLOAT),
    "par": ("courses_total_par", INT),
    "hole_pars": (_holes("courses_par"), INTS),
    "hole_yards": (_holes("courses_length_yards"), INTS),
    "purse": (_purse("total_prize_fund"), INT),
    "purse_currency": (_currency("total_prize_fund"), STR),
    "winner_id": ("winner_ref", INT),
    "winner": ("winner_name", STR),
}

PLAYERS = {
    **_SEASON,
    "player_id": ("code", INT),
    "player": ("playing_name", STR),
    "first_name": ("forename", STR),
    "last_name": ("playlastname", STR),
    "country": ("nationality", STR),
    "turned_pro_year": (_year("turned_pro"), INT),
    "joined_tour_year": (_year("joined_tour"), INT),
}

TABLES = {
    **_SEASON,
    "kind": ("_kind", STR),
    "table_id": ("code", STR),
    "table": ("full_name", STR),
    "short_name": STR,
    "tour": STR,
}

_LEADER = {
    "position": (_position("pos"), INT),
    "player_id": ("playerno", INT),
    "player": (lambda r: f"{_text(r, 'forename')} {_text(r, 'surname')}", STR),
    "first_name": ("forename", STR),
    "last_name": ("surname", STR),
    "country": ("nationality", STR),
    "value": ("oom_value", FLOAT),
    "events_played": ("tournaments_played", INT),
    "rounds_played": INT,
}

STANDINGS = {
    **_SEASON,
    "table_id": ("_asked.table", STR),
    "table": ("_file.full_name", STR),
    **_LEADER,
    "wins": INT,
    "top_tens": ("top_ten", INT),
    "low_round": (without("low_round", "0"), INT),
}

STATISTICS = {
    **_SEASON,
    "statistic_id": ("_asked.statistic", STR),
    "statistic": ("_file.full_name", STR),
    **_LEADER,
}

PRIZE_MONEY = {
    **_EVENT,
    "fund": ("fund_name", STR),
    "fund_total": ("fund_total_value", FLOAT),
    "place": ("_place", INT),
    "prize_money": ("fund_prize", FLOAT),
    "prize_percent": ("fund_perc", FLOAT),
    "purse": (_purse("_file.total_prize_fund"), INT),
    "purse_currency": (_currency("_file.total_prize_fund"), STR),
}

_ROUND_SCORES = {
    "score": (_score("score"), INT),
    "to_par": (_to_par("vspar"), INT),
    "status": (_status, STR),
    "round_scores": (_rounds("score_R{}"), INTS),
}

RESULTS = {
    **_EVENT,
    "position": (_position("pos"), INT),
    "player_id": ("member_no", INT),
    **_NAME,
    "amateur": (_amateur, BOOL),
    **_ROUND_SCORES,
    "made_cut": ("_made_cut", BOOL),
    "qualified": ("_qualified", BOOL),
    "prize_money": (_winnings, FLOAT),
    "currency": (lambda row: {"Euro": "EUR"}.get(word := _text(row, "_file.currency"), word), STR),
    "points": FLOAT,
}

LEADERBOARD = {
    **_EVENT,
    "position": (_position("pos"), INT),
    "player_id": ("member_no", INT),
    **_NAME,
    "amateur": (_amateur, BOOL),
    "world_rank": (without("owgr_ranking", "0"), INT),
    **_ROUND_SCORES,
    "rounds_to_par": (_rounds_to_par, INTS),
}

HOLE_SCORES = {
    **_EVENT,
    "player_id": ("member_no", INT),
    "player": ("playing_name", STR),
    "country": ("nationality", STR),
    "round": ("_round", INT),
    "hole": ("_hole", INT),
    "par": (_hole_par, INT),
    "score": ("_hole_scores", INT),
    "to_par": ("_hole_vspars", INT),
    "putts": ("_putts", INT),
    "fairway_hit": ("_fairway", BOOL),
    "green_hit": ("_gir", BOOL),
    "driving_distance": ("_drive", INT),
    "sand_save": ("_sand", BOOL),
}

TEE_TIMES = {
    **_EVENT,
    "round": ("_asked.round", INT),
    "group": ("match", INT),
    "tee_time": (_tee_time, LOCAL),
    "start_hole": ("tee", INT),
    "place_in_group": ("place", INT),
    "player_id": ("playerno", INT),
    **_NAME,
    "amateur": (_amateur, BOOL),
    "world_rank": (without("owgr_ranking", "0"), INT),
}

_PLAYER = {**_SEASON, "player_id": ("_asked.player", INT)}

PLAYER_EVENTS = {
    **_PLAYER,
    "event_id": ("tourn_code", STR),
    "event": ("tourn_name", STR),
    "start_date": (_date("tourn_start"), DATE),
    "entry_status": ("entry_text", STR),
    "position": (_position("final_pos"), INT),
    "tied": (_tied("final_pos"), BOOL),
    "score": (_score("t_score"), INT),
    "to_par": (_to_par("t_vspar"), INT),
    "round_scores": (_rounds("r{}_score"), INTS),
    "missed_cut": ("cut", BOOL),
    "prize_money": (_winnings, FLOAT),
}

PLAYER_STANDINGS = {
    **_PLAYER,
    "table_id": ("oom_code", STR),
    "table": ("oom_name", STR),
    "tour": STR,
    "position": (_position("pos"), INT),
    "tied": (_tied("pos"), BOOL),
    "points": FLOAT,
    "prize_money": ("cash", FLOAT),
}

PLAYER_STATISTICS = {
    **_PLAYER,
    "statistic_id": ("stats_code", STR),
    "statistic": ("stats_name", STR),
    "tour": STR,
    "position": (_position("pos"), INT),
    "tied": (_tied("pos"), BOOL),
    "value": FLOAT,
    "sample": ("rh_played", INT),
    "sample_unit": (lambda r: {"R": "rounds", "H": "holes"}.get(_text(r, "rh_type")), STR),
}


def _side_of(rows: list[_Row]) -> Iterator[_Row]:
    """The players of a result, each marked by the divider rows (``CUT``, ``EOQ``) it stands above or below.

    A row that has only a position is a divider. A player who withdrew is listed last whatever they had made.
    """
    dividers = {_text(r, "pos") for r in rows if not r.get("member_no")}
    passed: set[str] = set()
    for row in rows:
        if not row.get("member_no"):
            passed.add(_text(row, "pos"))
            continue
        side = {
            key: divider not in passed if divider in dividers and _status(row) is None else None
            for key, divider in (("_made_cut", "CUT"), ("_qualified", "EOQ"))
        }
        yield {**row, **side}


def _hole_rows(row: _Row) -> Iterator[_Row]:
    """One row per hole a player has a score on; the file has each round's 18 values in one text."""
    fields = ("hole_scores", "hole_vspars", "putts", "fairway", "gir", "drive", "sand")
    for number in _ROUNDS:
        cells = {f"_{f}": _text(row, f"{f}_R{number}").split(",") for f in fields}
        for index, score in enumerate(cells["_hole_scores"]):
            if not score.strip():
                continue
            hole = {key: values[index] if index < len(values) else None for key, values in cells.items()}
            yield {**row, **hole, "_round": number, "_hole": index + 1}


def parse_let_schedule(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tournament of a season: dates, course, par and length by hole, purse and winner.

    Args:
        raw: What ``let_schedule()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_schedule
            from sportsdataverse.golf.let_parsers import parse_let_schedule

            df = parse_let_schedule(let_schedule(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "tournaments.tournaments_entry")), SCHEDULE, return_as_pandas)


def parse_let_players(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of a season: country, and the years they turned professional and joined the tour.

    Args:
        raw: What ``let_players()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_players
            from sportsdataverse.golf.let_parsers import parse_let_players

            df = parse_let_players(let_players(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "players.players_entry")), PLAYERS, return_as_pandas)


def parse_let_tables(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per table a season has, standings then statistics, with the code that asks for it.

    Args:
        raw: What ``let_tables()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_tables
            from sportsdataverse.golf.let_parsers import parse_let_tables

            df = parse_let_tables(let_tables(season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**row, "_kind": kind}
        for kind, path in (("standings", "ooms.ooms_entry"), ("statistics", "stats.stats_entry"))
        for row in nodes(raw, path)
    ]
    return table(_with(raw, rows), TABLES, return_as_pandas)


def parse_let_standings(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player in one of a season's standings: position, points or money, wins and top tens.

    Args:
        raw: What ``let_standings()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_standings
            from sportsdataverse.golf.let_parsers import parse_let_standings

            df = parse_let_standings(let_standings(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "oom.oom_entry")), STANDINGS, return_as_pandas)


def parse_let_statistics(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player in one of a season's statistics: position and value.

    Args:
        raw: What ``let_statistics()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_statistics
            from sportsdataverse.golf.let_parsers import parse_let_statistics

            df = parse_let_statistics(let_statistics(season=2026, statistic_id="Z2", return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "oom.oom_entry")), STATISTICS, return_as_pandas)


def parse_let_prize_money(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per finishing place: what a tournament pays it.

    Args:
        raw: What ``let_prize_money()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_prize_money
            from sportsdataverse.golf.let_parsers import parse_let_prize_money

            df = parse_let_prize_money(let_prize_money(event_id="1918", season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**fund, **prize, "_place": place}
        for fund in nodes(raw, "prize_funds.fund")
        for place, prize in enumerate(nodes(fund, "prizes.prize"), 1)
    ]
    return table(_with(raw, rows), PRIZE_MONEY, return_as_pandas)


def parse_let_results(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: finish, score by round, whether they made the cut, points and prize money.

    Args:
        raw: What ``let_results()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_results
            from sportsdataverse.golf.let_parsers import parse_let_results

            df = parse_let_results(let_results(event_id="1918", season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, list(_side_of(nodes(raw, "result.result_entry")))), RESULTS, return_as_pandas)


def _entrants(raw: Any) -> list[_Row]:
    """The players of a leaderboard, without its divider rows."""
    return [row for row in nodes(raw, "scores.scores_entry") if row.get("member_no")]


def parse_let_leaderboard(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: position, score and to par, in total and by round, live or final.

    Args:
        raw: What ``let_leaderboard()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_leaderboard
            from sportsdataverse.golf.let_parsers import parse_let_leaderboard

            df = parse_let_leaderboard(let_leaderboard(event_id="1918", season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, _entrants(raw)), LEADERBOARD, return_as_pandas)


def parse_let_hole_scores(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per hole a player finished: score, par, putts, fairway, green and driving distance.

    Args:
        raw: What ``let_hole_scores()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_hole_scores
            from sportsdataverse.golf.let_parsers import parse_let_hole_scores

            df = parse_let_hole_scores(let_hole_scores(event_id="1918", season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [hole for row in _entrants(raw) for hole in _hole_rows(row)]
    return table(_with(raw, rows), HOLE_SCORES, return_as_pandas)


def parse_let_tee_times(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of a round: group, tee time and starting hole.

    Args:
        raw: What ``let_tee_times()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_tee_times
            from sportsdataverse.golf.let_parsers import parse_let_tee_times

            df = parse_let_tee_times(let_tee_times(event_id="1918", season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [row for row in nodes(raw, "draw.draw_entry") if row.get("playerno")]
    return table(_with(raw, rows), TEE_TIMES, return_as_pandas)


def parse_let_player_events(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tournament a player entered in a season: finish, score by round and prize money.

    Args:
        raw: What ``let_player_events()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_player_events
            from sportsdataverse.golf.let_parsers import parse_let_player_events

            df = parse_let_player_events(let_player_events(player_id=912606, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "tourns.tourn_details")), PLAYER_EVENTS, return_as_pandas)


def parse_let_player_standings(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per standings table a player is in: position, points or money.

    Args:
        raw: What ``let_player_standings()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_player_standings
            from sportsdataverse.golf.let_parsers import parse_let_player_standings

            df = parse_let_player_standings(let_player_standings(player_id=912606, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "ooms.tourn_details")), PLAYER_STANDINGS, return_as_pandas)


def parse_let_player_statistics(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per statistic a player has in a season: position, value and the rounds or holes counted.

    Args:
        raw: What ``let_player_statistics()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import let_player_statistics
            from sportsdataverse.golf.let_parsers import parse_let_player_statistics

            df = parse_let_player_statistics(let_player_statistics(player_id=912606, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_with(raw, nodes(raw, "stats.tourn_details")), PLAYER_STATISTICS, return_as_pandas)
