"""Parsers for MyFantasyLeague's developer API (``mfl_*``): leagues, rosters, results, drafts and site-wide trends.

The API turns its XML into JSON as it is: every value is text, a list of one is the object itself, and text beside
attributes sits under ``$t``. Player and franchise ids are text with leading zeros, so they stay text here.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, STRS, UTC, at, nodes, request_of, table, without

__all__ = [
    "parse_mfl_aav",
    "parse_mfl_adp",
    "parse_mfl_all_rules",
    "parse_mfl_draft_results",
    "parse_mfl_franchises",
    "parse_mfl_free_agents",
    "parse_mfl_future_draft_picks",
    "parse_mfl_injuries",
    "parse_mfl_league",
    "parse_mfl_live_scoring",
    "parse_mfl_nfl_bye_weeks",
    "parse_mfl_nfl_schedule",
    "parse_mfl_player_ranks",
    "parse_mfl_player_roster_status",
    "parse_mfl_player_scores",
    "parse_mfl_players",
    "parse_mfl_playoff_bracket",
    "parse_mfl_playoff_brackets",
    "parse_mfl_points_allowed",
    "parse_mfl_projected_scores",
    "parse_mfl_rosters",
    "parse_mfl_rules",
    "parse_mfl_schedule",
    "parse_mfl_standings",
    "parse_mfl_trade_bait",
    "parse_mfl_transactions",
    "parse_mfl_trend",
    "parse_mfl_weekly_players",
    "parse_mfl_weekly_results",
]


def _instant(key: str) -> Callable[[dict[str, Any]], int | None]:
    """The Unix time under ``key`` (seconds, as text), in milliseconds."""
    return lambda row: int(row[key]) * 1000 if row.get(key) else None


def _ids(key: str) -> Callable[[dict[str, Any]], list[str] | None]:
    """The ids in a text such as ``"13794,14095,"``; null when the field is not in the row."""
    return lambda row: None if row.get(key) is None else _split(row[key])


def _split(text: str) -> list[str]:
    return [part for part in text.split(",") if part]


def _record(number: int, column: str) -> Callable[[dict[str, Any]], Any]:
    """Wins, losses or ties: the league's own column, else that part of ``"10-3-0"``."""

    def value(row: dict[str, Any]) -> Any:
        parts = str(row.get("h2hwlt") or "").split("-")
        return row.get(column) if row.get(column) is not None else parts[number] if len(parts) == 3 else None

    return value


def _us_day(row: dict[str, Any]) -> str | None:
    """``"Nov 29, 2026"`` as ``"2026-11-29"``."""
    parts = str(row.get("exp_return") or "").replace(",", "").split()
    if len(parts) != 3 or parts[0][:3] not in _MONTHS:
        return row.get("exp_return") or None
    return f"{parts[2]}-{_MONTHS.index(parts[0][:3]) + 1:02d}-{parts[1]:0>2}"


_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def _starters(row: dict[str, Any]) -> str | None:
    """The starting lineup rules as text, such as ``"QB 1, RB 1-6"``."""
    return ", ".join(f"{p.get('name')} {p.get('limit')}" for p in nodes(row, "starters.position")) or None


def _moves(row: dict[str, Any]) -> list[str]:
    """The parts of ``"added,|dropped,"``, ``"added,|12.00|dropped,"`` or, in an auction, ``"player|12|comment"``."""
    return str(row.get("transaction") or "").split("|")


def _in_auction(row: dict[str, Any]) -> bool:
    return str(row.get("type") or "").startswith("AUCTION_")


def _added(row: dict[str, Any]) -> list[str] | None:
    """The players a move adds. An auction adds one when it is won, not with each bid."""
    parts = _moves(row)
    if len(parts) < 2 or (_in_auction(row) and row.get("type") != "AUCTION_WON"):
        return None
    return _split(parts[0])


def _dropped(row: dict[str, Any]) -> list[str] | None:
    parts = _moves(row)
    return None if len(parts) < 2 or _in_auction(row) else _split(parts[-1])


def _bid(row: dict[str, Any]) -> str | None:
    parts = _moves(row)
    return parts[1] if len(parts) > 2 else None


def _bid_player(row: dict[str, Any]) -> str | None:
    return _moves(row)[0] or None if _in_auction(row) else None


def _of_league(raw: Any) -> dict[str, Any]:
    """The season and league every row of the answer belongs to."""
    asked = request_of(raw)
    return {"season": asked.get("season"), "league_id": asked.get("L")}


def _sides(raw: Any, matchup: dict[str, Any]) -> list[dict[str, Any]]:
    """A matchup's franchises, each with the other one's id.

    A franchise without an opponent is matched with itself and called a tie: it is one row, with no opponent or result.
    """
    sides = nodes(matchup, "franchise")
    ids = [side.get("id") for side in sides]
    if len(ids) == 2 and ids[0] is not None and ids[0] == ids[1]:
        return [{**_of_league(raw), **sides[0], "opponent_id": None, "result": None, "isHome": None}]
    return [
        {**_of_league(raw), **side, "opponent_id": ids[1 - i] if len(ids) == 2 else None}
        for i, side in enumerate(sides)
    ]


def _week_sides(raw: Any, path: str) -> list[dict[str, Any]]:
    """A week's franchises: those in a matchup, then those the answer lists beside the matchups, who had none."""
    week = at(raw, path)
    paired = [
        {**side, "regularSeason": matchup.get("regularSeason")}
        for matchup in nodes(raw, f"{path}.matchup")
        for side in _sides(raw, matchup)
    ]
    alone = [{**_of_league(raw), **side} for side in nodes(raw, f"{path}.franchise")]
    return [{**side, "week": week.get("week")} for side in [*paired, *alone]]


_LEAGUE = {"season": INT, "league_id": STR}
TREND = {"season": INT, "player_id": ("id", STR), "percent": FLOAT}
LEAGUE = {
    **_LEAGUE,
    "name": STR,
    "franchises": ("franchises.count", INT),
    "head_to_head": ("h2h", BOOL),
    "start_week": ("startWeek", INT),
    "last_regular_season_week": ("lastRegularSeasonWeek", INT),
    "end_week": ("endWeek", INT),
    "roster_size": ("rosterSize", INT),
    "taxi_squad": ("taxiSquad", INT),
    "injured_reserve": ("injuredReserve", INT),
    "starters": (_starters, STR),
    "best_lineup": ("bestLineup", BOOL),
    "copies_per_player": ("rostersPerPlayer", INT),
    "waiver_type": ("currentWaiverType", STR),
    "uses_salaries": ("usesSalaries", BOOL),
    "score_decimals": ("precision", INT),
}
FRANCHISES = {
    **_LEAGUE,
    "franchise_id": ("id", STR),
    "franchise_name": ("name", STR),
    "division_id": ("division", STR),
    "division_name": STR,
    "waiver_order": ("waiverSortOrder", INT),
    "blind_bid_balance": ("bbidAvailableBalance", FLOAT),
}
RULES = {
    **_LEAGUE,
    "positions": STR,
    "event": ("event.$t", STR),
    "points": ("points.$t", STR),
    "range": ("range.$t", STR),
}
ALL_RULES = {
    "event": ("abbreviation.$t", STR),
    "name": ("shortDescription.$t", STR),
    "description": ("detailedDescription.$t", STR),
    "for_players": ("isPlayer", BOOL),
    "for_teams": ("isTeam", BOOL),
    "for_coaches": ("isCoach", BOOL),
}
ROSTERS = {
    **_LEAGUE,
    "week": INT,
    "franchise_id": STR,
    "player_id": ("id", STR),
    "status": STR,
    "acquired": ("drafted", STR),
    "salary": FLOAT,
    "contract_year": ("contractYear", STR),
    "contract_status": ("contractStatus", STR),
    "contract_info": ("contractInfo", STR),
}
FREE_AGENTS = {**_LEAGUE, "player_id": ("id", STR)}
SCHEDULE = {
    **_LEAGUE,
    "week": INT,
    "franchise_id": ("id", STR),
    "opponent_id": STR,
    "is_home": ("isHome", BOOL),
    "score": FLOAT,
    "result": STR,
}
STANDINGS = {
    **_LEAGUE,
    "place": INT,
    "franchise_id": ("id", STR),
    "franchise_name": ("fname", STR),
    "wins": (_record(0, "h2hw"), INT),
    "losses": (_record(1, "h2hl"), INT),
    "ties": (_record(2, "h2ht"), INT),
    "win_percentage": ("h2hpct", FLOAT),
    "streak": ("strk", STR),
    "points_for": ("pf", FLOAT),
    "average_points_for": ("avgpf", FLOAT),
    "points_against": ("pa", FLOAT),
    "average_points_against": ("avgpa", FLOAT),
    "all_play_percentage": ("all_play_pct", FLOAT),
    "power_rank": ("pwr", FLOAT),
    "victory_points": ("vp", FLOAT),
    "blind_bid_balance": (lambda row: str(row.get("bbidbalance") or "").replace("$", ""), FLOAT),
}
WEEKLY_RESULTS = {
    **_LEAGUE,
    "week": INT,
    "regular_season": ("regularSeason", BOOL),
    "franchise_id": ("id", STR),
    "opponent_id": STR,
    "is_home": ("isHome", BOOL),
    "score": FLOAT,
    "best_score": ("opt_pts", FLOAT),
    "result": STR,
    "starters": (_ids("starters"), STRS),
    "bench": (_ids("nonstarters"), STRS),
    "best_lineup": (_ids("optimal"), STRS),
}
WEEKLY_PLAYERS = {
    **_LEAGUE,
    "week": INT,
    "franchise_id": STR,
    "player_id": ("id", STR),
    "status": STR,
    "score": FLOAT,
    "in_best_lineup": ("shouldStart", BOOL),
}
LIVE_SCORING = {
    **_LEAGUE,
    "week": INT,
    "franchise_id": ("id", STR),
    "opponent_id": STR,
    "is_home": ("isHome", BOOL),
    "score": FLOAT,
    "seconds_remaining": ("gameSecondsRemaining", INT),
    "players_yet_to_play": ("playersYetToPlay", INT),
    "players_playing": ("playersCurrentlyPlaying", INT),
}
PLAYER_SCORES = {
    **_LEAGUE,
    "week": STR,
    "player_id": ("id", STR),
    "score": FLOAT,
    "available": ("isAvailable", BOOL),
}
PROJECTED_SCORES = {**_LEAGUE, "week": INT, "player_id": ("id", STR), "score": FLOAT}
DRAFT_RESULTS = {
    **_LEAGUE,
    "unit": STR,
    "round": INT,
    "pick": INT,
    "overall": INT,
    "franchise_id": ("franchise", STR),
    "player_id": ("player", STR),
    "picked_at": (_instant("timestamp"), UTC),
}
FUTURE_DRAFT_PICKS = {
    **_LEAGUE,
    "franchise_id": STR,
    "draft_season": ("year", INT),
    "round": INT,
    "original_franchise_id": ("originalPickFor", STR),
}
TRANSACTIONS = {
    **_LEAGUE,
    "timestamp": (_instant("timestamp"), UTC),
    "type": STR,
    "franchise_id": ("franchise", STR),
    "added": (_added, STRS),
    "dropped": (_dropped, STRS),
    "bid": (_bid, FLOAT),
    "bid_player_id": (_bid_player, STR),
    "trade_partner_id": ("franchise2", STR),
    "gave_up": (_ids("franchise1_gave_up"), STRS),
    "received": (_ids("franchise2_gave_up"), STRS),
    "activated": (_ids("activated"), STRS),
    "deactivated": (_ids("deactivated"), STRS),
    "promoted": (_ids("promoted"), STRS),
    "demoted": (_ids("demoted"), STRS),
}
TRADE_BAIT = {
    **_LEAGUE,
    "franchise_id": STR,
    "offered": (_ids("willGiveUp"), STRS),
    "wanted": ("inExchangeFor", STR),
    "updated_at": (_instant("timestamp"), UTC),
}
ROSTER_STATUS = {
    **_LEAGUE,
    "player_id": STR,
    "franchise_id": STR,
    "status": STR,
    "is_free_agent": BOOL,
}
PLAYOFF_BRACKETS = {
    **_LEAGUE,
    "bracket_id": ("id", INT),
    "name": STR,
    "winner_title": ("bracketWinnerTitle", STR),
    "teams": ("teamsInvolved", INT),
    "start_week": ("startWeek", INT),
    "start_week_games": ("startWeekGames", INT),
}
PLAYOFF_BRACKET = {
    **_LEAGUE,
    "bracket_id": INT,
    "week": INT,
    "game_id": INT,
    "home_seed": ("home.seed", INT),
    "home_franchise_id": ("home.franchise_id", STR),
    "home_points": ("home.points", FLOAT),
    "home_winner_of_game": ("home.winner_of_game", INT),
    "home_loser_of_game": ("home.loser_of_game", INT),
    "away_seed": ("away.seed", INT),
    "away_franchise_id": ("away.franchise_id", STR),
    "away_points": ("away.points", FLOAT),
    "away_winner_of_game": ("away.winner_of_game", INT),
    "away_loser_of_game": ("away.loser_of_game", INT),
}
POINTS_ALLOWED = {**_LEAGUE, "nfl_team": STR, "position": ("name", STR), "points": FLOAT}
PLAYERS = {
    "player_id": ("id", STR),
    "name": STR,
    "position": STR,
    "team": STR,
    "is_rookie": (lambda row: row.get("status") == "R", BOOL),
    "jersey": STR,
    "birth_date": (_instant("birthdate"), DATE),
    "height": INT,
    "weight": INT,
    "college": STR,
    "draft_year": INT,
    "draft_round": INT,
    "draft_pick": INT,
    "draft_team": STR,
    "espn_id": INT,
    "cbs_id": INT,
    "stats_id": INT,
    "stats_global_id": (lambda row: None if row.get("stats_global_id") == "0" else row.get("stats_global_id"), INT),
    "rotowire_id": INT,
    "rotoworld_id": INT,
    "fleaflicker_id": INT,
    "sportradar_id": ("sportsdata_id", STR),
}
ADP = {
    "season": INT,
    "rank": INT,
    "player_id": ("id", STR),
    "average_pick": ("averagePick", FLOAT),
    "earliest_pick": ("minPick", INT),
    "latest_pick": ("maxPick", INT),
    "drafts_selected_in": ("draftsSelectedIn", INT),
    "percent_selected": ("draftSelPct", FLOAT),
    "drafts": INT,
    "updated_at": (_instant("timestamp"), UTC),
}
AAV = {
    "season": INT,
    "rank": INT,
    "player_id": ("id", STR),
    "average_value": ("averageValue", FLOAT),
    "lowest_value": ("minValue", FLOAT),
    "highest_value": ("maxValue", FLOAT),
    "percent_selected": ("auctionSelPct", FLOAT),
    "auctions": INT,
    "updated_at": (_instant("timestamp"), UTC),
}
PLAYER_RANKS = {
    "season": INT,
    "position": STR,
    "rank": INT,
    "player_id": ("id", STR),
    "last_week_rank": ("last_week", INT),
    "change": (without("change", "NEW"), INT),
}
INJURIES = {
    "season": INT,
    "week": INT,
    "player_id": ("id", STR),
    "status": STR,
    "details": STR,
    "expected_return": (_us_day, DATE),
    "updated_at": (_instant("timestamp"), UTC),
}
NFL_SCHEDULE = {
    "season": INT,
    "week": INT,
    "kickoff": (_instant("kickoff"), UTC),
    "home_team": ("home.id", STR),
    "home_score": ("home.score", INT),
    "home_spread": ("home.spread", FLOAT),
    "away_team": ("away.id", STR),
    "away_score": ("away.score", INT),
    "away_spread": ("away.spread", FLOAT),
    "seconds_remaining": ("gameSecondsRemaining", INT),
}
BYE_WEEKS = {"season": INT, "team": ("id", STR), "bye_week": INT}


def parse_mfl_league(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the league and its settings.

    Args:
        raw: The ``league`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LEAGUE` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_league
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_league

            df = parse_mfl_league(mfl_league(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    league = at(raw, "league")
    return table([{**league, **_of_league(raw)}] if isinstance(league, dict) else [], LEAGUE, return_as_pandas)


def parse_mfl_franchises(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per franchise of the league.

    Args:
        raw: The ``league`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FRANCHISES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_franchises
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_franchises

            df = parse_mfl_franchises(mfl_franchises(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    names = {d.get("id"): d.get("name") for d in nodes(raw, "league.divisions.division")}
    rows = [
        {**row, **_of_league(raw), "division_name": names.get(row.get("division"))}
        for row in nodes(raw, "league.franchises.franchise")
    ]
    return table(rows, FRANCHISES, return_as_pandas)


def parse_mfl_rules(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per scoring rule per group of positions.

    Args:
        raw: The ``rules`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RULES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_rules
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_rules

            df = parse_mfl_rules(mfl_rules(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**rule, **_of_league(raw), "positions": group.get("positions")}
        for group in nodes(raw, "rules.positionRules")
        for rule in nodes(group, "rule")
    ]
    return table(rows, RULES, return_as_pandas)


def parse_mfl_all_rules(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per scoring rule the site has.

    Args:
        raw: The ``allRules`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ALL_RULES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_all_rules
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_all_rules

            df = parse_mfl_all_rules(mfl_all_rules(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "allRules.rule"), ALL_RULES, return_as_pandas)


def parse_mfl_rosters(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on a roster.

    Args:
        raw: The ``rosters`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTERS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_rosters
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_rosters

            df = parse_mfl_rosters(mfl_rosters(league_id="54040", season=2020, week=3, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**player, **_of_league(raw), "franchise_id": team.get("id"), "week": team.get("week")}
        for team in nodes(raw, "rosters.franchise")
        for player in nodes(team, "player")
    ]
    return table(rows, ROSTERS, return_as_pandas)


def parse_mfl_free_agents(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player no franchise has.

    Args:
        raw: The ``freeAgents`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FREE_AGENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_free_agents
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_free_agents

            raw = mfl_free_agents(league_id="54040", position="TE", season=2020, return_parsed=False)
            df = parse_mfl_free_agents(raw)
            print(df.shape)
    """
    rows = [
        {**player, **_of_league(raw)}
        for unit in nodes(raw, "freeAgents.leagueUnit")
        for player in nodes(unit, "player")
    ]
    return table(rows, FREE_AGENTS, return_as_pandas)


def parse_mfl_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per franchise per game of the fantasy schedule.

    Args:
        raw: The ``schedule`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_schedule
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_schedule

            df = parse_mfl_schedule(mfl_schedule(league_id="54040", season=2020, week=3, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**side, "week": week.get("week")}
        for week in nodes(raw, "schedule.weeklySchedule")
        for matchup in nodes(week, "matchup")
        for side in _sides(raw, matchup)
    ]
    return table(rows, SCHEDULE, return_as_pandas)


def parse_mfl_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per franchise, in the order of the standings.

    Args:
        raw: The ``leagueStandings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_standings
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_standings

            df = parse_mfl_standings(mfl_standings(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**row, **_of_league(raw), "place": place}
        for place, row in enumerate(nodes(raw, "leagueStandings.franchise"), start=1)
    ]
    return table(rows, STANDINGS, return_as_pandas)


def parse_mfl_weekly_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per franchise per game of a week, and one for a franchise without a game.

    Args:
        raw: The ``weeklyResults`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`WEEKLY_RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_weekly_results
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_weekly_results

            raw = mfl_weekly_results(league_id="54040", season=2020, week=3, return_parsed=False)
            df = parse_mfl_weekly_results(raw)
            print(df.shape)
    """
    return table(_week_sides(raw, "weeklyResults"), WEEKLY_RESULTS, return_as_pandas)


def parse_mfl_weekly_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on a roster in a week, with the points scored.

    Args:
        raw: The ``weeklyResults`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`WEEKLY_PLAYERS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_weekly_players
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_weekly_players

            raw = mfl_weekly_players(league_id="54040", season=2020, week=3, return_parsed=False)
            df = parse_mfl_weekly_players(raw)
            print(df.shape)
    """
    # A franchise with two games in the week is listed in both, with the same players.
    teams = {str(side.get("id")): side for side in _week_sides(raw, "weeklyResults")}
    rows = [
        {**player, **_of_league(raw), "week": team["week"], "franchise_id": team.get("id")}
        for team in teams.values()
        for player in nodes(team, "player")
    ]
    return table(rows, WEEKLY_PLAYERS, return_as_pandas)


def parse_mfl_live_scoring(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per franchise per game of a week, as it stands, and one for a franchise without a game.

    Args:
        raw: The ``liveScoring`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LIVE_SCORING` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_live_scoring
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_live_scoring

            df = parse_mfl_live_scoring(mfl_live_scoring(league_id="54040", season=2020, week=3, return_parsed=False))
            print(df.shape)
    """
    return table(_week_sides(raw, "liveScoring"), LIVE_SCORING, return_as_pandas)


def parse_mfl_player_scores(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: fantasy points in the week, or the season so far.

    Args:
        raw: The ``playerScores`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_SCORES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_player_scores
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_player_scores

            raw = mfl_player_scores(league_id="54040", limit=5, season=2020, week=3, return_parsed=False)
            df = parse_mfl_player_scores(raw)
            print(df.shape)
    """
    rows = [{**row, **_of_league(raw)} for row in nodes(raw, "playerScores.playerScore")]
    return table(rows, PLAYER_SCORES, return_as_pandas)


def parse_mfl_projected_scores(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: projected fantasy points in the week.

    Args:
        raw: The ``projectedScores`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PROJECTED_SCORES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_projected_scores
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_projected_scores

            raw = mfl_projected_scores(league_id="54040", limit=5, season=2020, week=3, return_parsed=False)
            df = parse_mfl_projected_scores(raw)
            print(df.shape)
    """
    week = at(raw, "projectedScores.week")
    rows = [{**row, **_of_league(raw), "week": week} for row in nodes(raw, "projectedScores.playerScore")]
    return table(rows, PROJECTED_SCORES, return_as_pandas)


def parse_mfl_draft_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pick, in the order of the draft.

    Args:
        raw: The ``draftResults`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DRAFT_RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_draft_results
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_draft_results

            df = parse_mfl_draft_results(mfl_draft_results(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**pick, **_of_league(raw), "unit": unit.get("unit"), "overall": number}
        for unit in nodes(raw, "draftResults.draftUnit")
        for number, pick in enumerate(nodes(unit, "draftPick"), start=1)
    ]
    return table(rows, DRAFT_RESULTS, return_as_pandas)


def parse_mfl_future_draft_picks(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per pick a franchise holds in a coming draft.

    Args:
        raw: The ``futureDraftPicks`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FUTURE_DRAFT_PICKS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_future_draft_picks
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_future_draft_picks

            raw = mfl_future_draft_picks(league_id="54040", season=2020, return_parsed=False)
            df = parse_mfl_future_draft_picks(raw)
            print(df.shape)
    """
    rows = [
        {**pick, **_of_league(raw), "franchise_id": team.get("id")}
        for team in nodes(raw, "futureDraftPicks.franchise")
        for pick in nodes(team, "futureDraftPick")
    ]
    return table(rows, FUTURE_DRAFT_PICKS, return_as_pandas)


def parse_mfl_transactions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per transaction, newest first.

    Args:
        raw: The ``transactions`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TRANSACTIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_transactions
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_transactions

            df = parse_mfl_transactions(mfl_transactions(league_id="54040", season=2020, week=3, return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, **_of_league(raw)} for row in nodes(raw, "transactions.transaction")]
    return table(rows, TRANSACTIONS, return_as_pandas)


def parse_mfl_trade_bait(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per franchise with something to trade.

    Args:
        raw: The ``tradeBait`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TRADE_BAIT` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_trade_bait
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_trade_bait

            df = parse_mfl_trade_bait(mfl_trade_bait(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, **_of_league(raw)} for row in nodes(raw, "tradeBaits.tradeBait")]
    return table(rows, TRADE_BAIT, return_as_pandas)


def parse_mfl_player_roster_status(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player per franchise that has the player, or one without a franchise for a free agent.

    Args:
        raw: The ``playerRosterStatus`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTER_STATUS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_player_roster_status
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_player_roster_status

            raw = mfl_player_roster_status(league_id="54040", player_id="13189,12620", season=2020, week=3, return_parsed=False)
            df = parse_mfl_player_roster_status(raw)
            print(df.shape)
    """
    rows = [
        {**where, **_of_league(raw), "player_id": player.get("id"), "is_free_agent": player.get("is_fa") or False}
        for player in nodes(raw, "playerRosterStatuses.playerStatus")
        for where in nodes(player, "roster_franchise") or [{}]
    ]
    return table(rows, ROSTER_STATUS, return_as_pandas)


def parse_mfl_playoff_brackets(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per playoff bracket.

    Args:
        raw: The ``playoffBrackets`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYOFF_BRACKETS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_playoff_brackets
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_playoff_brackets

            df = parse_mfl_playoff_brackets(mfl_playoff_brackets(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, **_of_league(raw)} for row in nodes(raw, "playoffBrackets.playoffBracket")]
    return table(rows, PLAYOFF_BRACKETS, return_as_pandas)


def parse_mfl_playoff_bracket(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game of a playoff bracket.

    Args:
        raw: The ``playoffBracket`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYOFF_BRACKET` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_playoff_bracket
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_playoff_bracket

            raw = mfl_playoff_bracket(bracket_id=1, league_id="37920", season=2020, return_parsed=False)
            df = parse_mfl_playoff_bracket(raw)
            print(df.shape)
    """
    bracket = at(raw, "playoffBracket.bracket_id")
    rows = [
        {**game, **_of_league(raw), "bracket_id": bracket, "week": week.get("week")}
        for week in nodes(raw, "playoffBracket.playoffRound")
        for game in nodes(week, "playoffGame")
    ]
    return table(rows, PLAYOFF_BRACKET, return_as_pandas)


def parse_mfl_points_allowed(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per NFL team per position.

    Args:
        raw: The ``pointsAllowed`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`POINTS_ALLOWED` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_points_allowed
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_points_allowed

            df = parse_mfl_points_allowed(mfl_points_allowed(league_id="54040", season=2020, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**position, **_of_league(raw), "nfl_team": team.get("id")}
        for team in nodes(raw, "pointsAllowed.team")
        for position in nodes(team, "position")
    ]
    return table(rows, POINTS_ALLOWED, return_as_pandas)


def parse_mfl_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player.

    Args:
        raw: The ``players`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYERS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_players
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_players

            df = parse_mfl_players(mfl_players(player_id="13189,0531,14836", season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "players.player"), PLAYERS, return_as_pandas)


def parse_mfl_adp(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: where drafts take the player, on average.

    Args:
        raw: The ``adp`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ADP` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_adp
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_adp

            df = parse_mfl_adp(mfl_adp(period="AUG15", season=2026, return_parsed=False))
            print(df.shape)
    """
    shared = {
        "season": request_of(raw).get("season"),
        "drafts": at(raw, "adp.totalDrafts"),
        "timestamp": at(raw, "adp.timestamp"),
    }
    return table([{**row, **shared} for row in nodes(raw, "adp.player")], ADP, return_as_pandas)


def parse_mfl_aav(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: what auctions pay for the player, on average.

    Args:
        raw: The ``aav`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`AAV` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_aav
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_aav

            df = parse_mfl_aav(mfl_aav(period="AUG15", season=2026, return_parsed=False))
            print(df.shape)
    """
    shared = {
        "season": request_of(raw).get("season"),
        "auctions": at(raw, "aav.totalAuctions"),
        "timestamp": at(raw, "aav.timestamp"),
    }
    return table([{**row, **shared} for row in nodes(raw, "aav.player")], AAV, return_as_pandas)


def parse_mfl_trend(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: the percentage of leagues that added, dropped, started, traded or own the player.

    Args:
        raw: The ``topAdds``, ``topDrops``, ``topStarters``, ``topTrades`` or ``topOwns`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TREND` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_top_adds
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_trend

            df = parse_mfl_trend(mfl_top_adds(limit=5, season=2026, return_parsed=False))
            print(df.shape)
    """
    season = request_of(raw).get("season")
    keys = ("topAdds", "topDrops", "topStarters", "topTrades", "topOwns")
    rows = [{**row, "season": season} for key in keys for row in nodes(raw, f"{key}.player")]
    return table(rows, TREND, return_as_pandas)


def parse_mfl_player_ranks(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranked player.

    Args:
        raw: The ``playerRanks`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_RANKS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_player_ranks
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_player_ranks

            df = parse_mfl_player_ranks(mfl_player_ranks(position="TE", season=2026, return_parsed=False))
            print(df.shape)
    """
    shared = {"season": request_of(raw).get("season"), "position": at(raw, "player_ranks.pos")}
    return table([{**row, **shared} for row in nodes(raw, "player_ranks.player")], PLAYER_RANKS, return_as_pandas)


def parse_mfl_injuries(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on the injury report.

    Args:
        raw: The ``injuries`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`INJURIES` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_injuries
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_injuries

            df = parse_mfl_injuries(mfl_injuries(season=2026, week=10, return_parsed=False))
            print(df.shape)
    """
    shared = {
        "season": request_of(raw).get("season"),
        "week": at(raw, "injuries.week"),
        "timestamp": at(raw, "injuries.timestamp"),
    }
    return table([{**row, **shared} for row in nodes(raw, "injuries.injury")], INJURIES, return_as_pandas)


def parse_mfl_nfl_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per NFL game.

    Args:
        raw: The ``nflSchedule`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`NFL_SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_nfl_schedule
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_nfl_schedule

            df = parse_mfl_nfl_schedule(mfl_nfl_schedule(season=2026, week=3, return_parsed=False))
            print(df.shape)
    """
    season = request_of(raw).get("season")
    rows = []
    for week in nodes(raw, "nflSchedule") + nodes(raw, "fullNflSchedule.nflSchedule"):
        for game in nodes(week, "matchup"):
            sides = {"home" if team.get("isHome") == "1" else "away": team for team in nodes(game, "team")}
            rows.append({**game, **sides, "season": season, "week": week.get("week")})
    return table(rows, NFL_SCHEDULE, return_as_pandas)


def parse_mfl_nfl_bye_weeks(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per NFL team.

    Args:
        raw: The ``nflByeWeeks`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BYE_WEEKS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.myfantasyleague import mfl_nfl_bye_weeks
            from sportsdataverse.providers.myfantasyleague.mfl_parsers import parse_mfl_nfl_bye_weeks

            df = parse_mfl_nfl_bye_weeks(mfl_nfl_bye_weeks(season=2026, return_parsed=False))
            print(df.shape)
    """
    season = request_of(raw).get("season")
    return table([{**row, "season": season} for row in nodes(raw, "nflByeWeeks.team")], BYE_WEEKS, return_as_pandas)
