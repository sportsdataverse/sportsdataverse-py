"""Match rows for the three Yahoo tennis queries that send whole draws.

``tennisTournament``, ``tennisMatchesByDate`` and ``tennisTournamentsByDate`` answer
``data.tennisTournaments[].events[].matches[]``. The generic parser stops at the tournament, which leaves every match
inside one JSON text cell; :func:`parse_yahoo_tennis_matches` returns the matches themselves, one row each, with the
tournament and event they belong to.

The two sides are ``player_1_*`` and ``player_2_*`` and ``winner`` is 1 or 2, as in the ESPN tennis frames, so the
two sources line up. Ids stay ``Utf8``, as everywhere in the Yahoo family (``ten.p.1068``).
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._espn_nodes import _dict, _dicts, _frame, _int, _text

__all__ = ["YAHOO_TENNIS_MATCHES_SCHEMA", "parse_yahoo_tennis_matches"]

_SIDES = (1, 2)
_SETS = 5

YAHOO_TENNIS_MATCHES_SCHEMA: dict[str, Any] = {
    "tournament_id": pl.String,
    "tournament_name": pl.String,
    "tournament_status": pl.String,
    "tournament_start": pl.String,
    "tournament_end": pl.String,
    "venue_city": pl.String,
    "venue_state": pl.String,
    "venue_country": pl.String,
    "season": pl.Int64,
    "level": pl.String,
    "event_id": pl.String,
    "event_name": pl.String,
    "gender": pl.String,
    "match_type": pl.String,
    "match_id": pl.String,
    "match_date": pl.String,
    "start_time": pl.String,
    "match_status": pl.String,
    "round": pl.String,
    "winner": pl.Int64,
    "url": pl.String,
    **{
        f"player_{side}_{col}": dtype
        for side in _SIDES
        for col, dtype in {
            "id": pl.String,
            "name": pl.String,
            "country": pl.String,
            "partner_id": pl.String,
            "partner_name": pl.String,
            "partner_country": pl.String,
            "seed": pl.Int64,
            "sets_won": pl.Int64,
            **{f"set_{n}": pl.Int64 for n in range(1, _SETS + 1)},
            **{f"set_{n}_tiebreak": pl.Int64 for n in range(1, _SETS + 1)},
        }.items()
    },
}


def _id(value: Any) -> str | None:
    """An id as text: Yahoo sends one tournament id as ``65`` in one query and ``"65"`` in another."""
    return str(value) if isinstance(value, int) and not isinstance(value, bool) else _text(value)


def _sets_won(match: dict[str, Any], side: int, scores: list[dict[str, Any]]) -> int | None:
    """Yahoo's own count, else the sets of a finished match counted (``tennisTournamentsByDate`` sends no count).

    A forfeited match keeps the null Yahoo gives it: its last set was not played out.
    """
    given = _int(match.get(f"side{side}SetsWon"))
    if given is not None or match.get("status") != "FINAL" or not scores:
        return given
    other = 3 - side
    won = 0
    for score in scores:
        mine, theirs = _int(score.get(f"side{side}Score")), _int(score.get(f"side{other}Score"))
        if mine is None or theirs is None:
            return None  # A missing score is not a lost set.
        won += int(mine > theirs)
    return won


def _side(match: dict[str, Any], side: int, scores: list[dict[str, Any]]) -> dict[str, Any]:
    people = _dicts(match.get(f"side{side}Players"))
    first, second = [*people, {}, {}][:2]
    row: dict[str, Any] = {
        "id": _id(first.get("playerId")),
        "name": _text(first.get("displayName")),
        "country": _text(_dict(first.get("country")).get("name")),
        "partner_id": _id(second.get("playerId")),
        "partner_name": _text(second.get("displayName")),
        "partner_country": _text(_dict(second.get("country")).get("name")),
        "seed": _int(match.get(f"side{side}Seed")),
        "sets_won": _sets_won(match, side, scores),
    }
    for score in scores:
        n = _int(score.get("setNumber"))
        if n in range(1, _SETS + 1):
            row[f"set_{n}"] = _int(score.get(f"side{side}Score"))
            row[f"set_{n}_tiebreak"] = _int(score.get(f"side{side}TieBreakerScore"))
    return {f"player_{side}_{k}": v for k, v in row.items()}


def _winner(match: dict[str, Any]) -> int | None:
    """1 or 2: the side whose players are in ``winnerIds``; None when nobody won."""
    ids = match.get("winnerIds")
    won = set(ids) if isinstance(ids, list) else set()
    for side in _SIDES:
        if won & {p.get("playerId") for p in _dicts(match.get(f"side{side}Players"))} - {None}:
            return side
    return None


def _rows(payload: Any) -> Iterator[dict[str, Any]]:
    for tournament in _dicts(_dict(_dict(payload).get("data")).get("tennisTournaments")):
        venue = _dict(tournament.get("venue"))
        # The tournament's own league, gender, champions and eventGroupId describe one of its events, not all of
        # them (Wimbledon's row says ATP with the women's draws inside), so none of those is copied to a match.
        tournament_row = {
            "tournament_name": _text(tournament.get("displayName")),
            "tournament_status": _text(tournament.get("tournamentStatus")),
            "tournament_start": _text(tournament.get("startTime")),
            "tournament_end": _text(tournament.get("endTime")),
            "venue_city": _text(venue.get("city")),
            "venue_state": _text(venue.get("state")),
            "venue_country": _text(venue.get("country")),
        }
        for event in _dicts(tournament.get("events")):
            for match in _dicts(event.get("matches")):
                scores = _dicts(match.get("setScores"))
                yield {
                    **tournament_row,
                    "tournament_id": _id(event.get("tournamentId")) or _id(tournament.get("tournamentId")),
                    "season": _int(event.get("season")),
                    "level": _text(event.get("level")),
                    "event_id": _id(event.get("eventGroupId")) or _id(match.get("tournId")),
                    "event_name": _text(event.get("eventDisplayName")),
                    "gender": _text(event.get("gender")),
                    "match_type": _text(event.get("matchType")) or _text(match.get("matchType")),
                    "match_id": _id(match.get("matchId")),
                    # "2026-07-01-05:00": a date with a UTC offset stuck to it.
                    "match_date": (_text(match.get("startDate")) or "")[:10] or None,
                    "start_time": _text(match.get("startTime")),
                    "match_status": _text(match.get("status")),
                    "round": _text(_dict(match.get("tennisRound")).get("displayName")),
                    "winner": _winner(match),
                    "url": _text(_dict(match.get("alias")).get("url")),
                    **_side(match, 1, scores),
                    **_side(match, 2, scores),
                }


def parse_yahoo_tennis_matches(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Yahoo tennis draws: one row per match, set scores included.

    Args:
        raw: The body of ``yahoo_tennis_tournament``, ``yahoo_tennis_matches_by_date`` or
            ``yahoo_tennis_tournaments_by_date`` (``return_parsed=False``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`YAHOO_TENNIS_MATCHES_SCHEMA` columns: the tournament and the event (men's singles,
        mixed doubles, ...) a match belongs to, its date, round and status, and both sides as ``player_1_*`` and
        ``player_2_*`` with seed, sets won, and games and tiebreak points per set. A doubles side fills the
        ``partner`` columns too. ``winner`` is 1 or 2, null for a match that was cancelled or is not over.
        ``season``, ``level`` and ``event_name`` are null from ``yahoo_tennis_tournaments_by_date``, which does not
        send them. A body without matches gives zero rows with the same columns.

    Example:
        Quick start::

            from sportsdataverse.providers.yahoo.yahoo_shangrila import yahoo_tennis_tournament
            from sportsdataverse.providers.yahoo.yahoo_tennis_parsers import parse_yahoo_tennis_matches

            raw = yahoo_tennis_tournament(tournament_id="65", season="2026", return_parsed=False)
            df = parse_yahoo_tennis_matches(raw)

        Pipeline next step (one line)::

            df.filter(pl.col("round") == "Finals").select("event_name", "player_1_name", "player_2_name", "winner")
    """
    return _frame(list(_rows(raw)), YAHOO_TENNIS_MATCHES_SCHEMA, return_as_pandas)
