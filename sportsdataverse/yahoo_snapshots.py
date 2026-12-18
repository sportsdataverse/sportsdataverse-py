"""Daily snapshots from Yahoo Sports, the second host for injuries, game odds and transactions.

Yahoo reports these as current state only, like ESPN (:mod:`sportsdataverse.espn_snapshots`,
:mod:`sportsdataverse.espn_daily_snapshots`), so every frame is stamped with an ``as_of_date``
for daily append. Yahoo ids stay in ``yahoo_*`` columns and reach an ``espn_*team_id`` column only
where the two ids are a documented identity (NFL, NBA).

Example:
    Today's NFL injury report from Yahoo::

        from sportsdataverse.yahoo_snapshots import yahoo_injuries_snapshot
        df = yahoo_injuries_snapshot("nfl")

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from typing import Any

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse.espn_daily_snapshots import (
    _UTC,
    _american,
    _day,
    _frame,
    _key,
    _slugs,
    _utc,
)
from sportsdataverse.espn_snapshots import _as_id, _as_int, _gather, _list, _mapping, _text

__all__ = [
    "YAHOO_INJURY_SNAPSHOT_SCHEMA",
    "YAHOO_ODDS_SNAPSHOT_SCHEMA",
    "YAHOO_TRANSACTION_SNAPSHOT_SCHEMA",
    "parse_yahoo_injuries_snapshot",
    "parse_yahoo_odds_snapshot",
    "parse_yahoo_transactions_snapshot",
    "yahoo_injuries_snapshot",
    "yahoo_odds_snapshot",
    "yahoo_transactions_snapshot",
]

#: Yahoo's league key for each league slug (``nfl.t.22``, ``ncaab.g.<id>``).
_YAHOO_LEAGUES: dict[str, str] = {
    "nfl": "nfl",
    "nba": "nba",
    "wnba": "wnba",
    "nhl": "nhl",
    "mlb": "mlb",
    "cfb": "ncaaf",
    "mbb": "ncaab",
    "wbb": "ncaaw",
}


#: Leagues where a Yahoo team number IS the ESPN team id, so ``espn_*team_id`` is filled from
#: ``yahoo_*team_id``. NFL: 32 of 32 clubs (``nfl/yahoo_pbp/to_espn_summary._espn_team_number``);
#: NBA: the 30 franchises (``nba/nba_crosswalk._yahoo_team_id``). Nowhere else -- in college
#: football Kentucky is Yahoo 69 and ESPN 96 -- so other leagues keep the ESPN column null. The
#: values are the ESPN ids the identity covers (NFL 1-30, 33 BAL, 34 HOU; NBA 1-30); any other
#: number is left null rather than guessed.
_YAHOO_ESPN_TEAM_IDENTITY: dict[str, frozenset[int]] = {
    "nfl": frozenset({*range(1, 31), 33, 34}),
    "nba": frozenset(range(1, 31)),
}


#: One row per injured player on Yahoo's league injury report. ``yahoo_*`` ids are Yahoo's own
#: strings (``nfl.t.22``, ``nfl.p.33175``); ``espn_team_id`` is set only where the ids are a
#: documented identity (NFL, NBA).
YAHOO_INJURY_SNAPSHOT_SCHEMA: dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "yahoo_team_id": pl.Utf8,
    "espn_team_id": pl.Int64,
    "team_abbreviation": pl.Utf8,
    "team_display_name": pl.Utf8,
    "yahoo_player_id": pl.Utf8,
    "player_display_name": pl.Utf8,
    "player_position": pl.Utf8,
    "injury_type_id": pl.Utf8,
    "injury_type_name": pl.Utf8,
    "injury_description": pl.Utf8,
    "injury_start_date": pl.Date,
}


#: One row per (game, bet, option) on Yahoo's playbook odds: a two-way market is two rows. Yahoo
#: prices one consensus line (``provider`` ``ACTION_NETWORK`` on 2026-12-15) per bet type
#: (``MONEY_LINE`` / ``SPREAD`` / ``OVER_UNDER``) and phase: a game that has started keeps its
#: ``PREGAME`` bet and adds a ``LIVE`` one (``bet_event_state``; every final NFL game on
#: 2026-12-15 carried both, 6 bets a game). ``option_value`` is the points or total line (null
#: for a moneyline), ``option_key`` names it (``points`` / ``over`` / ``under``).
YAHOO_ODDS_SNAPSHOT_SCHEMA: dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "yahoo_game_id": pl.Utf8,
    "game_status": pl.Utf8,
    "start_time": _UTC,
    "season": pl.Int64,
    "yahoo_home_team_id": pl.Utf8,
    "yahoo_away_team_id": pl.Utf8,
    "espn_home_team_id": pl.Int64,
    "espn_away_team_id": pl.Int64,
    "bet_id": pl.Int64,
    "bet_type": pl.Utf8,
    "bet_status": pl.Utf8,
    "bet_event_state": pl.Utf8,
    "provider": pl.Utf8,
    "option_id": pl.Int64,
    "option_name": pl.Utf8,
    "yahoo_option_team_id": pl.Utf8,
    "espn_option_team_id": pl.Int64,
    "option_key": pl.Utf8,
    "option_value": pl.Float64,
    "odds_american": pl.Int64,
    "odds_decimal": pl.Float64,
    "wager_percentage": pl.Float64,
}


#: One row per transaction on one Yahoo team's page. Yahoo serves transactions per team only
#: (NFL: 32 requests, ~186 KB each, the whole season -- 290 rows for ARI on 2026-12-15).
#: ``transaction_key`` is a sha1 of ``transaction_date|yahoo_team_id|yahoo_player_id|type_id``, the
#: stable fields (the date without Yahoo's UTC offset): Yahoo gives a transaction no id of its
#: own, and its ``comment`` text can be edited, which must not mint a second ledger row (the four
#: fields were unique across all 290 ARI rows on 2026-12-15). A row without a player or type id
#: adds the comment, so two such moves on one day keep separate rows; it gets a new key if Yahoo
#: later edits that comment or fills in the id.
YAHOO_TRANSACTION_SNAPSHOT_SCHEMA: dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "transaction_date": pl.Date,
    "yahoo_team_id": pl.Utf8,
    "espn_team_id": pl.Int64,
    "yahoo_team_from_id": pl.Utf8,
    "yahoo_team_to_id": pl.Utf8,
    "type_id": pl.Utf8,
    "type_short_name": pl.Utf8,
    "type_name": pl.Utf8,
    "comment": pl.Utf8,
    "yahoo_player_id": pl.Utf8,
    "player_display_name": pl.Utf8,
    "player_position": pl.Utf8,
    "transaction_key": pl.Utf8,
}


_ASCII_NUMBER = re.compile(r"[1-9][0-9]{0,5}")


def _yahoo_espn_team_id(yahoo_team_id: Any, league: str) -> int | None:
    """The ESPN team id for a Yahoo ``{league}.t.{n}`` id where the two are the same number."""
    covered = _YAHOO_ESPN_TEAM_IDENTITY.get(league)
    if covered is None or not isinstance(yahoo_team_id, str):
        return None
    prefix, _, number = yahoo_team_id.rpartition(".")
    if prefix != f"{_YAHOO_LEAGUES[league]}.t" or not _ASCII_NUMBER.fullmatch(number):
        return None
    return int(number) if int(number) in covered else None


def _yahoo_league(league: str, label: str) -> str:
    if league not in _YAHOO_LEAGUES:
        raise ValueError(f"{label}: unknown league {league!r} -- known leagues: {', '.join(_YAHOO_LEAGUES)}")
    return _YAHOO_LEAGUES[league]


def _yahoo_get(query: str, params: Mapping[str, Any]) -> Any:
    from sportsdataverse.providers.yahoo.yahoo_shangrila_runtime import _get as _yget

    return _yget(f"https://graphite-secure.sports.yahoo.com/v1/query/shangrila/{query}", params=dict(params))


def _first_position(player: Mapping[str, Any]) -> str | None:
    positions = _list(player.get("positions"))
    return _text(positions[0], "abbreviation") if positions else None


def parse_yahoo_injuries_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten Yahoo's ``leagueInjuries`` payload to one row per injured player.

    Args:
        payload: Raw JSON dict from ``yahoo_league_injuries(league_id=..., return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug (``nfl``, ``nba``, ...) written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`YAHOO_INJURY_SNAPSHOT_SCHEMA`'s columns, never a raise.

    Example:
        Parse a captured payload::

            from sportsdataverse.yahoo_snapshots import parse_yahoo_injuries_snapshot
            df = parse_yahoo_injuries_snapshot(payload, league="nfl")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: list[dict[str, Any]] = []
    for lg in _list(_mapping(_mapping(payload).get("data")).get("leagues")):
        for team in _list(_mapping(lg).get("teams")):
            if not isinstance(team, Mapping):
                continue
            team_id = _text(team, "teamId")
            for player in _list(team.get("players")):
                if not isinstance(player, Mapping):
                    continue
                injury = _mapping(player.get("injury"))
                rows.append(
                    {
                        "as_of_date": stamp,
                        "league": league,
                        "yahoo_team_id": team_id,
                        "espn_team_id": _yahoo_espn_team_id(team_id, league),
                        "team_abbreviation": _text(team, "abbreviation"),
                        "team_display_name": _text(team, "fullName"),
                        "yahoo_player_id": _text(player, "playerId"),
                        "player_display_name": _text(player, "displayName"),
                        "player_position": _first_position(player),
                        "injury_type_id": _text(injury, "typeId"),
                        "injury_type_name": _text(injury, "typeName"),
                        "injury_description": _text(injury, "description"),
                        "injury_start_date": _day(injury.get("startDate")),
                    }
                )
    df = pl.DataFrame(rows, schema=YAHOO_INJURY_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def yahoo_injuries_snapshot(
    leagues: str | Sequence[str] = ("nfl",),
    *,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch Yahoo's league injury report for one or more leagues (one request each).

    Measured on 2026-12-15 for ``nfl`` only (32 teams, 459 players); other leagues use the same
    persisted query with Yahoo's league key and are unverified.

    Args:
        leagues: One league slug or a sequence; defaults to ``("nfl",)``.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between league requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`YAHOO_INJURY_SNAPSHOT_SCHEMA`'s columns, long over league.

    Raises:
        ValueError: If a league slug has no Yahoo league key (before any request).
            Also the last error when no request succeeded and it was an HTTP 400 / 422.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Today's NFL report from Yahoo::

            from sportsdataverse.yahoo_snapshots import yahoo_injuries_snapshot
            df = yahoo_injuries_snapshot("nfl")

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    keys = {slug: _yahoo_league(slug, "yahoo_injuries_snapshot") for slug in slugs}
    frames = _gather(
        slugs,
        lambda slug: parse_yahoo_injuries_snapshot(
            _yahoo_get("leagueInjuries", {"leagueId": keys[slug]}), league=slug, as_of_date=stamp
        ),
        request_delay=request_delay,
        label="yahoo_injuries_snapshot",
    )
    return _frame(frames, YAHOO_INJURY_SNAPSHOT_SCHEMA, return_as_pandas)


def _as_float(value: Any) -> float | None:
    """A finite float, else ``None`` (a bool, text, ``inf`` / ``nan`` or an overflow)."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def parse_yahoo_odds_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten Yahoo's ``playbookLeagueOdds`` payload to one row per (game, bet, option).

    Args:
        payload: Raw JSON dict from ``yahoo_playbook_league_odds(league=..., return_parsed=False)``.
            The games sit under ``data.leagues[].{league}Games``; ``None`` or a malformed
            payload yields a zero-row frame.
        league: League slug (``nfl``, ``nba``, ...) written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`YAHOO_ODDS_SNAPSHOT_SCHEMA`'s columns; a game without bets
        contributes no row, never a raise.

    Example:
        Moneylines only::

            from sportsdataverse.yahoo_snapshots import parse_yahoo_odds_snapshot
            df = parse_yahoo_odds_snapshot(payload, league="nba")
            df.filter(pl.col("bet_type") == "MONEY_LINE")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: list[dict[str, Any]] = []
    for lg in _list(_mapping(_mapping(payload).get("data")).get("leagues")):
        lg_map = _mapping(lg)
        games = [g for key, value in lg_map.items() if key.endswith("Games") for g in _list(value)]
        for game in games:
            if not isinstance(game, Mapping):
                continue
            home_id, away_id = _text(game, "homeTeamId"), _text(game, "awayTeamId")
            base = {
                "as_of_date": stamp,
                "league": league,
                "yahoo_game_id": _text(game, "gameId"),
                "game_status": _text(game, "status"),
                "start_time": _utc(game.get("startTime")),
                "season": _as_int(game.get("season")),
                "yahoo_home_team_id": home_id,
                "yahoo_away_team_id": away_id,
                "espn_home_team_id": _yahoo_espn_team_id(home_id, league),
                "espn_away_team_id": _yahoo_espn_team_id(away_id, league),
            }
            for bet in _list(game.get("bets")):
                if not isinstance(bet, Mapping):
                    continue
                for option in _list(bet.get("options")):
                    if not isinstance(option, Mapping):
                        continue
                    team_ids = _list(option.get("teamIds"))
                    option_team = team_ids[0] if team_ids and isinstance(team_ids[0], str) else None
                    detail = _mapping((_list(option.get("optionDetails")) or [None])[0])
                    rows.append(
                        {
                            **base,
                            "bet_id": _as_id(bet.get("id"), "yahoo.bet.id"),
                            "bet_type": _text(bet, "type"),
                            "bet_status": _text(bet, "status"),
                            "bet_event_state": _text(bet, "eventState"),
                            "provider": _text(bet, "provider"),
                            "option_id": _as_id(option.get("id"), "yahoo.option.id"),
                            "option_name": _text(option, "name"),
                            "yahoo_option_team_id": option_team,
                            "espn_option_team_id": _yahoo_espn_team_id(option_team, league),
                            "option_key": _text(detail, "key"),
                            "option_value": _as_float(detail.get("value")),
                            "odds_american": _american(option.get("americanOdds")),
                            "odds_decimal": _as_float(option.get("decimalOdds")),
                            "wager_percentage": _as_float(option.get("wagerPercentage")),
                        }
                    )
    df = pl.DataFrame(rows, schema=YAHOO_ODDS_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def yahoo_odds_snapshot(
    leagues: str | Sequence[str] = ("nfl", "nba"),
    *,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch Yahoo's playbook game odds for one or more leagues (one request each).

    With no date argument Yahoo serves its current slate: on 2026-12-15 ``nfl`` returned the
    15 games of the week just played (all ``FINAL``, 90 bets) and ``nba`` the 2 games that
    night (``PREGAME``). Other leagues are unverified.

    Args:
        leagues: One league slug or a sequence; defaults to ``("nfl", "nba")``.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between league requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`YAHOO_ODDS_SNAPSHOT_SCHEMA`'s columns, long over league.

    Raises:
        ValueError: If a league slug has no Yahoo league key (before any request).
            Also the last error when no request succeeded and it was an HTTP 400 / 422.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Tonight's NBA consensus lines::

            from sportsdataverse.yahoo_snapshots import yahoo_odds_snapshot
            df = yahoo_odds_snapshot("nba")

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    keys = {slug: _yahoo_league(slug, "yahoo_odds_snapshot") for slug in slugs}
    frames = _gather(
        slugs,
        lambda slug: parse_yahoo_odds_snapshot(
            _yahoo_get("playbookLeagueOdds", {"league": keys[slug]}), league=slug, as_of_date=stamp
        ),
        request_delay=request_delay,
        label="yahoo_odds_snapshot",
    )
    return _frame(frames, YAHOO_ODDS_SNAPSHOT_SCHEMA, return_as_pandas)


def parse_yahoo_transactions_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten Yahoo's ``teamTransactions`` payload to one row per transaction.

    Args:
        payload: Raw JSON dict from ``yahoo_team_transactions(team_id=..., return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug (``nfl``, ``nba``, ...) written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`YAHOO_TRANSACTION_SNAPSHOT_SCHEMA`'s columns, never a raise.

    Example:
        Parse a captured team page::

            from sportsdataverse.yahoo_snapshots import parse_yahoo_transactions_snapshot
            df = parse_yahoo_transactions_snapshot(payload, league="nfl")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: list[dict[str, Any]] = []
    for team in _list(_mapping(_mapping(payload).get("data")).get("teams")):
        if not isinstance(team, Mapping):
            continue
        team_id = _text(team, "teamId")
        for record in _list(team.get("transactions")):
            if not isinstance(record, Mapping):
                continue
            type_ = _mapping(record.get("type"))
            player = _mapping(record.get("player"))
            when, type_id, comment = (_text(record, "transactionDate"), _text(type_, "id"), _text(record, "comment"))
            player_id = _text(player, "playerId")
            key = [_day(when) or when, team_id, player_id, type_id]
            if not player_id or not type_id:
                key.append(f"comment:{comment or ''}")
            rows.append(
                {
                    "as_of_date": stamp,
                    "league": league,
                    "transaction_date": _day(when),
                    "yahoo_team_id": team_id,
                    "espn_team_id": _yahoo_espn_team_id(team_id, league),
                    "yahoo_team_from_id": _text(_mapping(record.get("teamFrom")), "teamId"),
                    "yahoo_team_to_id": _text(_mapping(record.get("teamTo")), "teamId"),
                    "type_id": type_id,
                    "type_short_name": _text(type_, "shortName"),
                    "type_name": _text(type_, "longName"),
                    "comment": comment,
                    "yahoo_player_id": player_id,
                    "player_display_name": _text(player, "displayName"),
                    "player_position": _first_position(player),
                    "transaction_key": _key(*key),
                }
            )
    df = pl.DataFrame(rows, schema=YAHOO_TRANSACTION_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def yahoo_transactions_snapshot(
    league: str,
    yahoo_team_ids: str | Sequence[str],
    *,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch Yahoo's per-team transaction pages for the given teams.

    Yahoo has no league-level transaction feed: each team is one request (NFL 32, ~186 KB and
    the whole season each), sequential and ``request_delay`` apart. The ESPN league feed
    (:func:`espn_transactions_snapshot`) is one request per league, so this is the costlier
    second source; the caller decides whether to run it daily.

    Args:
        league: League slug (``nfl``, ``nba``, ...).
        yahoo_team_ids: One Yahoo team id (``nfl.t.22``) or a sequence of them.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between team requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`YAHOO_TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over team.

    Raises:
        ValueError: If the league slug has no Yahoo league key (before any request).
            Also the last error when no request succeeded and it was an HTTP 400 / 422.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Every NFL club (Yahoo's NFL team number is the ESPN team id)::

            from sportsdataverse.yahoo_snapshots import yahoo_transactions_snapshot
            df = yahoo_transactions_snapshot("nfl", [f"nfl.t.{n}" for n in range(1, 35) if n not in (31, 32)])

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    _yahoo_league(league, "yahoo_transactions_snapshot")
    stamp = as_of_date or datetime.now(timezone.utc).date()
    frames = _gather(
        _slugs(yahoo_team_ids),
        lambda team_id: parse_yahoo_transactions_snapshot(
            _yahoo_get("teamTransactions", {"teamId": team_id}), league=league, as_of_date=stamp
        ),
        request_delay=request_delay,
        label=f"yahoo_transactions_snapshot({league})",
    )
    return _frame(frames, YAHOO_TRANSACTION_SNAPSHOT_SCHEMA, return_as_pandas)
