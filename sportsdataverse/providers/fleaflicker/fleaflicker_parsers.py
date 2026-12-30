"""Parsers for Fleaflicker's API (``fleaflicker_*``): leagues, rosters, box scores, drafts, trades, player pool.

A number comes as an object with its text (``formatted``) and its ``value``, and ``value`` is left out when it is 0, so
:func:`_number` reads an object without one as 0. A flag that is false is left out too. Owners are not returned.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, STR, STRS, UTC, at, nodes, request_of, table

__all__ = [
    "parse_fleaflicker_boxscore",
    "parse_fleaflicker_category_standings",
    "parse_fleaflicker_draft_board",
    "parse_fleaflicker_players",
    "parse_fleaflicker_roster",
    "parse_fleaflicker_roster_positions",
    "parse_fleaflicker_rosters",
    "parse_fleaflicker_rules",
    "parse_fleaflicker_scoreboard",
    "parse_fleaflicker_standings",
    "parse_fleaflicker_team_picks",
    "parse_fleaflicker_trades",
    "parse_fleaflicker_transactions",
]


def _number(path: str) -> Callable[[dict[str, Any]], Any]:
    """The number of the object at ``path``: 0 when it has a text but no value, null for a dash or no object."""

    def value(row: dict[str, Any]) -> Any:
        found = at(row, path)
        if not isinstance(found, dict):
            return found
        shown = any(c.isdigit() for c in str(found.get("formatted") or ""))
        number = found.get("value", 0 if shown else None)
        return round(number, 4) if isinstance(number, float) else number  # a 32-bit number: 25.58 comes as 25.579998

    return value


def _count(path: str) -> Callable[[dict[str, Any]], Any]:
    """The count at ``path``, 0 when the object around it is there without it."""

    def value(row: dict[str, Any]) -> Any:
        parent, _, key = path.rpartition(".")
        around = at(row, parent)
        return around.get(key, 0) if isinstance(around, dict) else None

    return value


def _flag(path: str) -> Callable[[dict[str, Any]], bool]:
    return lambda row: bool(at(row, path))


def _enum(path: str, prefix: str, default: str) -> Callable[[dict[str, Any]], str]:
    """A value of a named list without the list's name (``TRANSACTION_DROP`` is ``DROP``); the default is left out."""
    return lambda row: str(at(row, path) or default).removeprefix(prefix)


def _of_league(raw: Any) -> dict[str, Any]:
    """The sport and league every row of the answer belongs to; a request without a sport is about the NFL."""
    asked = request_of(raw)
    return {"sport": asked.get("sport") or "NFL", "league_id": asked.get("league_id")}


_LEAGUE = {"sport": STR, "league_id": INT}


def _player(at_: str = "") -> dict[str, Any]:
    """The columns of the league player at the dotted path ``at_``."""
    return {
        "player_id": (f"{at_}proPlayer.id", INT),
        "player": (f"{at_}proPlayer.nameFull", STR),
        "position": (f"{at_}proPlayer.position", STR),
        "pro_team": (f"{at_}proPlayer.proTeamAbbreviation", STR),
    }


def _team(at_: str = "team", name: str = "team") -> dict[str, Any]:
    return {f"{name}_id": (f"{at_}.id", INT), name: (f"{at_}.name", STR)}


def _record(at_: str, name: str) -> dict[str, Any]:
    return {
        f"{name}wins": (_count(f"{at_}.wins"), INT),
        f"{name}losses": (_count(f"{at_}.losses"), INT),
        f"{name}ties": (_count(f"{at_}.ties"), INT),
        f"{name}rank": (f"{at_}.rank", INT),
    }


def _over_games(key: str) -> Callable[[dict[str, Any]], Any]:
    """The sum of ``key`` over the player's games in the period; null when no game has it."""

    def value(row: dict[str, Any]) -> Any:
        found = [_number(key)(game) for game in nodes(row, "requestedGames")]
        known = [n for n in found if n is not None]
        return round(sum(known), 4) if known else None

    return value


_POINTS = {
    "points": (_over_games("pointsActual"), FLOAT),
    "projected_points": (_over_games("pointsProjected"), FLOAT),
}
_HEALTH = {
    "injury_status": ("proPlayer.injury.typeFull", STR),
    "injury": ("proPlayer.injury.description", STR),
    "percent_owned": (lambda row: _percent(at(row, "proPlayer.percentOwnedRatio")), FLOAT),
}


def _percent(ratio: Any) -> Any:
    return round(ratio * 100, 2) if isinstance(ratio, (int, float)) else ratio


STANDINGS = {
    **_LEAGUE,
    "season": INT,
    "division_id": INT,
    "division": STR,
    "team_id": ("id", INT),
    "team": ("name", STR),
    **_record("recordOverall", ""),
    "win_percentage": (_number("recordOverall.winPercentage"), FLOAT),
    **_record("recordDivision", "division_"),
    **_record("recordPostseason", "postseason_"),
    "points_for": (_number("pointsFor"), FLOAT),
    "points_against": (_number("pointsAgainst"), FLOAT),
    "streak": (_number("streak"), INT),
    "waiver_position": ("waiverPosition", INT),
    "waiver_budget": (_number("waiverAcquisitionBudget"), FLOAT),
    "draft_position": ("draftPosition", INT),
}
CATEGORY_STANDINGS = {
    **_LEAGUE,
    "season": INT,
    **_team("team"),
    "overall_rank": ("team.roto.overallRank", INT),
    "total_points": (_number("team.roto.points"), FLOAT),
    "category_id": ("category.id", INT),
    "category": ("category.nameSingular", STR),
    "abbreviation": ("category.abbreviation", STR),
    "lower_is_better": (_flag("category.lowerIsBetter"), BOOL),
    "value": (_number("value"), FLOAT),
    "category_rank": ("rank", INT),
    "category_points": (_number("rotoPoints"), FLOAT),
}
RULES = {
    **_LEAGUE,
    "group": STR,
    "category_id": ("category.id", INT),
    "category": ("category.nameSingular", STR),
    "abbreviation": ("category.abbreviation", STR),
    "description": STR,
    "points": (_number("points"), FLOAT),
    "for_every": ("forEvery", INT),
    "points_per": (_number("pointsPer"), FLOAT),
    "from_value": ("boundLower", FLOAT),
    "to_value": ("boundUpper", FLOAT),
    "is_bonus": (_flag("isBonus"), BOOL),
    "applies_to_all": (_flag("applyToAll"), BOOL),
    "applies_to": ("applyTo", STRS),
}
ROSTER_POSITIONS = {
    **_LEAGUE,
    "slot": ("label", STR),
    "group": (_enum("group", "", "BENCH"), STR),
    "starters": (lambda row: row.get("start", 0), INT),
    "minimum": (lambda row: row.get("min", 0), INT),
    "maximum": ("max", INT),
    "eligible_positions": ("eligibility", STRS),
}
SCOREBOARD = {
    **_LEAGUE,
    "season": INT,
    "period": INT,
    "period_start": ("start", UTC),
    "game_id": ("id", INT),
    **_team("home", "home_team"),
    "home_score": (_number("homeScore.score"), FLOAT),
    "home_projected": (_number("homeScore.projected"), FLOAT),
    "home_result": ("homeResult", STR),
    **_team("away", "away_team"),
    "away_score": (_number("awayScore.score"), FLOAT),
    "away_projected": (_number("awayScore.projected"), FLOAT),
    "away_result": ("awayResult", STR),
    "is_final": (_flag("isFinalScore"), BOOL),
    "is_in_progress": (_flag("isInProgress"), BOOL),
    "is_playoffs": (_flag("isPlayoffs"), BOOL),
}
BOXSCORE = {
    **_LEAGUE,
    "game_id": INT,
    "side": STR,
    **_team("owning_team"),
    "group": (_enum("group", "", "BENCH"), STR),
    "slot": STR,
    **_player(),
    **_POINTS,
}
ROSTERS = {
    **_LEAGUE,
    **_team("owning_team"),
    **_player(),
    "sportradar_id": (lambda row: next((i.get("id") for i in nodes(row, "proPlayer.externalIds")), None), STR),
    "is_keeper": (_flag("isKeeper"), BOOL),
    "on_trading_block": (_flag("isOnTradingBlock"), BOOL),
    **_HEALTH,
}
ROSTER = {
    **_LEAGUE,
    "team_id": INT,
    "group": (_enum("group", "", "BENCH"), STR),
    "slot": STR,
    **_player(),
    "is_keeper": (_flag("isKeeper"), BOOL),
    "on_trading_block": (_flag("isOnTradingBlock"), BOOL),
    **_POINTS,
    **_HEALTH,
}
TEAM_PICKS = {
    **_LEAGUE,
    "season": INT,
    "round": ("slot.round", INT),
    "slot": ("slot.slot", INT),
    "overall": ("slot.overall", INT),
    **_team("ownedBy", "team"),
    **_team("originalOwner", "original_team"),
}
DRAFT_BOARD = {
    **_LEAGUE,
    "overall": ("slot.overall", INT),
    "round": ("slot.round", INT),
    "slot": ("slot.slot", INT),
    **_team("team"),
    **_player("player."),
    "is_keeper": (_flag("keeper"), BOOL),
}
TRANSACTIONS = {
    **_LEAGUE,
    "timestamp": ("time", UTC),
    "type": (_enum("transaction.type", "TRANSACTION_", "ADD"), STR),
    **_team("transaction.team"),
    **_player("transaction.player."),
    "bid": ("transaction.bidAmount", INT),
    "trade_id": ("transaction.tradeId", INT),
}
TRADES = {
    **_LEAGUE,
    "trade_id": INT,
    "status": (_enum("status", "TRADE_STATUS_", "OPEN"), STR),
    "proposed_at": UTC,
    "approved_at": UTC,
    **_team("receiver"),
    "asset": STR,
    **_player(),
    "pick_season": ("season", INT),
    "pick_round": ("slot.round", INT),
    "pick_slot": ("slot.slot", INT),
}
PLAYERS = {
    **_LEAGUE,
    **_player(),
    "eligible_positions": ("proPlayer.positionEligibility", STRS),
    **_team("owner"),
    "is_keeper": (_flag("isKeeper"), BOOL),
    "listed_points": (_number("viewingActualPoints"), FLOAT),
    **_POINTS,
    **_HEALTH,
}


def parse_fleaflicker_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team, division by division.

    Args:
        raw: The ``FetchLeagueStandings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_standings
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_standings

            df = parse_fleaflicker_standings(fleaflicker_standings(league_id=206154, return_parsed=False))
            print(df.shape)
    """
    shared = {**_of_league(raw), "season": at(raw, "season")}
    rows = [
        {**team, **shared, "division_id": division.get("id"), "division": division.get("name")}
        for division in nodes(raw, "divisions")
        for team in nodes(division, "teams")
    ]
    return table(rows, STANDINGS, return_as_pandas)


def parse_fleaflicker_category_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team per category of a rotisserie league; none for a league that scores points.

    Args:
        raw: The ``FetchLeagueStandings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CATEGORY_STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_category_standings
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_category_standings

            raw = fleaflicker_category_standings(league_id=21579, season=2019, sport="MLB", return_parsed=False)
            df = parse_fleaflicker_category_standings(raw)
            print(df.shape)
    """
    shared = {**_of_league(raw), "season": at(raw, "season")}
    rows = [
        {**value, **shared, "team": team}
        for division in nodes(raw, "divisions")
        for team in nodes(division, "teams")
        for value in nodes(team, "roto.statValues")
    ]
    return table(rows, CATEGORY_STANDINGS, return_as_pandas)


def parse_fleaflicker_rules(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per scoring rule.

    Args:
        raw: The ``FetchLeagueRules`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RULES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_rules
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_rules

            df = parse_fleaflicker_rules(fleaflicker_rules(league_id=206154, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**rule, **_of_league(raw), "group": group.get("label")}
        for group in nodes(raw, "groups")
        for rule in nodes(group, "scoringRules")
    ]
    return table(rows, RULES, return_as_pandas)


def parse_fleaflicker_roster_positions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per slot of a roster.

    Args:
        raw: The ``FetchLeagueRules`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTER_POSITIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_roster_positions
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_roster_positions

            df = parse_fleaflicker_roster_positions(fleaflicker_roster_positions(league_id=206154, return_parsed=False))
            print(df.shape)
    """
    rows = [{**slot, **_of_league(raw)} for slot in nodes(raw, "rosterPositions")]
    return table(rows, ROSTER_POSITIONS, return_as_pandas)


def parse_fleaflicker_scoreboard(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game of a scoring period.

    Args:
        raw: The ``FetchLeagueScoreboard`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCOREBOARD` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_scoreboard
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_scoreboard

            df = parse_fleaflicker_scoreboard(fleaflicker_scoreboard(league_id=206154, period=5, return_parsed=False))
            print(df.shape)
    """
    period = at(raw, "schedulePeriod.low") or {}
    start = period.get("startEpochMilli")
    shared = {
        **_of_league(raw),
        "season": period.get("season") or request_of(raw).get("season"),
        "period": at(raw, "schedulePeriod.ordinal"),
        "start": None if start is None else int(start),
    }
    return table([{**game, **shared} for game in nodes(raw, "games")], SCOREBOARD, return_as_pandas)


def parse_fleaflicker_boxscore(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player in either lineup of a game, starters first.

    Args:
        raw: The ``FetchLeagueBoxscore`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BOXSCORE` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_boxscore
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_boxscore

            raw = fleaflicker_boxscore(game_id=47213790, league_id=206154, return_parsed=False)
            df = parse_fleaflicker_boxscore(raw)
            print(df.shape)
    """
    game = at(raw, "game") or {}
    rows = [
        {
            **slot[side],
            **_of_league(raw),
            "game_id": game.get("id"),
            "side": side,
            "owning_team": game.get(side),
            "group": group.get("group"),
            "slot": at(slot, "position.label"),
        }
        for side in ("home", "away")
        for group in nodes(raw, "lineups")
        for slot in nodes(group, "slots")
        if isinstance(slot.get(side), dict)
    ]
    return table(rows, BOXSCORE, return_as_pandas)


def parse_fleaflicker_rosters(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on a team.

    Args:
        raw: The ``FetchLeagueRosters`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTERS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_rosters
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_rosters

            df = parse_fleaflicker_rosters(fleaflicker_rosters(league_id=206154, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**player, **_of_league(raw), "owning_team": roster.get("team")}
        for roster in nodes(raw, "rosters")
        for player in nodes(roster, "players")
    ]
    return table(rows, ROSTERS, return_as_pandas)


def parse_fleaflicker_roster(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of the team, by lineup slot. An empty slot has no row.

    Args:
        raw: The ``FetchRoster`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTER` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_roster
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_roster

            df = parse_fleaflicker_roster(fleaflicker_roster(league_id=206154, team_id=1373501, return_parsed=False))
            print(df.shape)
    """
    shared = {**_of_league(raw), "team_id": request_of(raw).get("team_id")}
    rows = [
        {**slot["leaguePlayer"], **shared, "group": group.get("group"), "slot": at(slot, "position.label")}
        for group in nodes(raw, "groups")
        for slot in nodes(group, "slots")
        if isinstance(slot.get("leaguePlayer"), dict)
    ]
    return table(rows, ROSTER, return_as_pandas)


def parse_fleaflicker_team_picks(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pick the team holds.

    Args:
        raw: The ``FetchTeamPicks`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_PICKS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_team_picks
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_team_picks

            raw = fleaflicker_team_picks(league_id=206154, team_id=1373501, return_parsed=False)
            df = parse_fleaflicker_team_picks(raw)
            print(df.shape)
    """
    return table([{**pick, **_of_league(raw)} for pick in nodes(raw, "picks")], TEAM_PICKS, return_as_pandas)


def parse_fleaflicker_draft_board(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pick, in draft order.

    Args:
        raw: The ``FetchLeagueDraftBoard`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DRAFT_BOARD` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_draft_board
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_draft_board

            raw = fleaflicker_draft_board(league_id=12100, season=2026, sport="NHL", return_parsed=False)
            df = parse_fleaflicker_draft_board(raw)
            print(df.shape)
    """
    rows = [
        {**cell, **_of_league(raw)} for row in nodes(raw, "rows") for cell in nodes(row, "cells") if cell.get("slot")
    ]
    return table(sorted(rows, key=lambda r: at(r, "slot.overall") or 0), DRAFT_BOARD, return_as_pandas)


def parse_fleaflicker_transactions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player added, dropped, claimed or traded, newest first.

    Args:
        raw: The ``FetchLeagueTransactions`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TRANSACTIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_transactions
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_transactions

            df = parse_fleaflicker_transactions(fleaflicker_transactions(league_id=206154, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**item, **_of_league(raw), "time": int(item["timeEpochMilli"]) if item.get("timeEpochMilli") else None}
        for item in nodes(raw, "items")
        if isinstance(item.get("transaction"), dict)
    ]
    return table(rows, TRANSACTIONS, return_as_pandas)


def parse_fleaflicker_trades(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player or draft pick that changes hands, under the team that gets it, and per player it lets go.

    Args:
        raw: The ``FetchTrades`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TRADES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_trades
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_trades

            df = parse_fleaflicker_trades(fleaflicker_trades(league_id=206154, return_parsed=False))
            print(df.shape)
    """
    rows = []
    for trade in nodes(raw, "trades"):
        shared = {
            **_of_league(raw),
            "trade_id": trade.get("id"),
            "status": trade.get("status"),
            "proposed_at": int(trade["proposedOn"]) if trade.get("proposedOn") else None,
            "approved_at": int(trade["approvedOn"]) if trade.get("approvedOn") else None,
        }
        for side in nodes(trade, "teams"):
            for asset, key in (
                ("player", "playersObtained"),
                ("pick", "picksObtained"),
                ("released", "playersReleased"),
            ):
                rows += [{**got, **shared, "receiver": side.get("team"), "asset": asset} for got in nodes(side, key)]
    return table(rows, TRADES, return_as_pandas)


def parse_fleaflicker_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player, in the order asked for.

    Args:
        raw: The ``FetchPlayerListing`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYERS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.fleaflicker import fleaflicker_players
            from sportsdataverse.providers.fleaflicker.fleaflicker_parsers import parse_fleaflicker_players

            df = parse_fleaflicker_players(fleaflicker_players(league_id=206154, name="Allen", return_parsed=False))
            print(df.shape)
    """
    return table([{**row, **_of_league(raw)} for row in nodes(raw, "players")], PLAYERS, return_as_pandas)
