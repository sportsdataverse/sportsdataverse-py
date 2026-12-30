"""Parsers for the data in the pages of League One Volleyball's site.

Clubs and players are named by the site's short texts (``lovb-austin-volleyball``, ``reagan-rutherford``).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, STR, UTC, at, nodes, request_of, table

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl

__all__ = [
    "parse_lovb_player_match_stats",
    "parse_lovb_player_stats",
    "parse_lovb_player_totals",
    "parse_lovb_roster",
    "parse_lovb_schedule",
    "parse_lovb_standings",
    "parse_lovb_team_match_stats",
    "parse_lovb_team_stats",
]


def _set_score(key: str) -> Callable[[dict[str, Any]], Any]:
    """A field of the match's score, which the site sends as a list of one once it was played."""
    return lambda row: next((node.get(key) for node in nodes(row, "stats")), None)


def _inches(row: dict[str, Any]) -> int | None:
    """``"6-2"`` as inches."""
    feet, _, inches = str(row.get("height") or "").partition("-")
    return int(feet) * 12 + int(inches or 0) if feet else None


def _rank(key: str) -> Callable[[dict[str, Any]], int | None]:
    """A rank in the league; the site's 0 is a number it does not rank."""
    return lambda row: row.get(key) or None


def _named(*statistics: str) -> dict[str, Any]:
    """Statistics that are a number, each followed by its rank in the league."""
    columns: dict[str, Any] = {}
    for name in statistics:
        source = _SOURCES.get(name, name)
        columns[name] = (source, FLOAT)
        columns[f"{name}_rank"] = (_rank(f"{source}_ranking"), INT)
    return columns


_SOURCES = {
    "attack_errors": "errors",
    "point_scoring_percentage": "points_scoring_percentage",
    "kill_percentage": "kills_percentage",
    "block_percentage": "blocks_percentage",
    "dig_percentage": "digs_percentage",
    "transition_efficiency": "trans_efficiency",
    "good_touch_percentage": "good_touch",
    "good_pass_percentage": "good_pass",
    "opponent_in_system_percentage": "opp_in_sys",
    "dig_to_attack_percentage": "dig_to_create_percentage",
    "dig_to_kill_percentage": "dig_to_convert_percentage",
    "setting_kill_percentage": "team_kill",
    "setting_efficiency": "team_kill_efficiency",
}
_SET_COLUMNS = {
    f"{side}_set_{number}": (_set_score(f"set{number}_{key}"), INT)
    for number in range(1, 6)
    for side, key in (("home", "host"), ("away", "guest"))
}
SCHEDULE = {
    "season": INT,
    "match": ("gameSlug", STR),
    "match_id": ("game_id", INT),
    "start_time": ("startDate", UTC),
    "week": ("week_number", INT),
    "match_type": ("game_type", STR),
    "label": ("tag", STR),
    "event": ("special_event_description", STR),
    "is_over": ("stream_ended", BOOL),
    "home_team": ("host.slug", STR),
    "home_name": ("host.name", STR),
    "home_sets": (_set_score("won_set_host"), INT),
    "away_team": ("guest.slug", STR),
    "away_name": ("guest.name", STR),
    "away_sets": (_set_score("won_set_guest"), INT),
    **_SET_COLUMNS,
    "home_golden_set": (_set_score("golden_set_host"), INT),
    "away_golden_set": (_set_score("golden_set_guest"), INT),
    "venue": ("venue.name", STR),
    "city": ("venue.city", STR),
}
STANDINGS = {
    "season": INT,
    "table": INT,
    "place": ("position", INT),
    "team_id": ("team.id", INT),
    "team": ("team.slug", STR),
    "team_name": ("team.name", STR),
    "matches_played": ("match_played", INT),
    "wins": INT,
    "losses": ("lost", INT),
    "sets_won": INT,
    "sets_lost": INT,
    "points_won": ("points_earned", INT),
    "points_lost": INT,
    "wins_in_3": ("games_3s_won", INT),
    "wins_in_4": ("games_4s_won", INT),
    "wins_in_5": ("games_5s_won", INT),
    "losses_in_3": ("games_3s_lost", INT),
    "losses_in_4": ("games_4s_lost", INT),
    "losses_in_5": ("games_5s_lost", INT),
    "home_wins": ("games_home_won", INT),
    "home_losses": ("games_home_lost", INT),
    "away_wins": ("games_away_won", INT),
    "away_losses": ("games_away_lost", INT),
    "neutral_wins": ("games_neutral_won", INT),
    "neutral_losses": ("games_neutral_lost", INT),
}
_OPPONENTS = {
    "opponent_points": FLOAT,
    "opponent_kills": FLOAT,
    "opponent_kill_percentage": ("opponent_kills_percentage", FLOAT),
    "opponent_attack_efficiency": FLOAT,
    "opponent_blocks": FLOAT,
    "opponent_aces": FLOAT,
    "opponent_digs": FLOAT,
    "opponent_assists": FLOAT,
    "opponent_good_pass_percentage": ("opponent_good_pass", FLOAT),
    "opponent_pass_efficiency": FLOAT,
    "opponent_good_touch_percentage": ("opponent_good_touch", FLOAT),
}
_TEAM_NUMBERS = {
    **_named(
        "points",
        "point_scoring_percentage",
        "side_out_percentage",
        "kills",
        "kill_percentage",
        "attack_efficiency",
        "transition_efficiency",
        "attack_errors",
        "assists",
        "aces",
        "opponent_in_system_percentage",
        "good_pass_percentage",
        "pass_efficiency",
        "blocks",
        "block_percentage",
        "good_touch_percentage",
        "digs",
        "dig_percentage",
        "dig_to_attack_percentage",
        "dig_to_kill_percentage",
    ),
    **_OPPONENTS,
}
_TEAM = {"team_id": ("team.id", INT), "team": ("team.slug", STR), "team_name": ("team.name", STR)}
TEAM_STATS = {
    "season": INT,
    **_TEAM,
    "scope": ("type", STR),
    "opponent": ("opponent.slug", STR),
    "match_time": ("match_date", UTC),
    **_TEAM_NUMBERS,
}
PLAYER_STATS = {
    "season": INT,
    "player_id": ("athlete.id", INT),
    "player": ("athlete.slug", STR),
    "player_name": STR,
    "position": STR,
    "team": ("athlete.pro_team.slug", STR),
    "team_name": ("athlete.pro_team.name", STR),
    "scope": ("type", STR),
    **_named(
        "points",
        "kills",
        "kill_percentage",
        "assists",
        "setting_kill_percentage",
        "setting_efficiency",
        "aces",
        "opponent_in_system_percentage",
        "good_pass_percentage",
        "pass_efficiency",
        "blocks",
        "block_percentage",
        "good_touch_percentage",
        "digs",
        "dig_percentage",
    ),
    "dig_to_attack_percentage": ("create", FLOAT),
    "dig_to_attack_percentage_rank": (_rank("create_ranking"), INT),
}
_COUNTS = {
    "sets_played": INT,
    "points": INT,
    "kills": ("attack_kills", INT),
    "attack_errors": ("attack_e", INT),
    "attacks_blocked": ("attack_b", INT),
    "attack_attempts": ("attack_att", INT),
    "assists": ("setting_assist", INT),
    "setting_net": ("setting_success", INT),
    "set_attempts": ("setting_total", INT),
    "aces": ("serving_ace", INT),
    "service_errors": ("serving_e", INT),
    "serves_in_play_returned": ("serving_opp_att", INT),
    "serve_attempts": ("serving_att", INT),
    "good_receptions": ("reception_made", INT),
    "reception_errors": ("reception_error", INT),
    "reception_attempts": ("reception_att", INT),
    "digs": ("defense_digs", INT),
    "dig_attempts": ("defense_digs_total", INT),
    "digs_to_attack": ("defense_digs_created", INT),
    "blocks": ("block_blks", INT),
    "good_block_touches": ("block_blks_good", INT),
    "block_attempts": ("block_blks_att", INT),
}
PLAYER_TOTALS = {
    "season": INT,
    "stage": STR,
    "player_id": INT,
    "player": STR,
    "player_name": ("name", STR),
    "position": STR,
    "team": ("teamSlug", STR),
    **_COUNTS,
}
PLAYER_MATCH_STATS = {
    "season": INT,
    "match": STR,
    "match_id": ("game.id", INT),
    "part": STR,
    "player_id": ("athlete.id", INT),
    "player": ("athlete.slug", STR),
    "team": ("athlete.pro_team.slug", STR),
    "opponent": ("opponent.slug", STR),
    "sets_started": INT,
    **_COUNTS,
    "kill_percentage": ("attack_kill_percentage", FLOAT),
    "attack_efficiency": ("attack_effic", FLOAT),
    "setting_efficiency": ("setting_effic", FLOAT),
    "opponent_in_system_percentage": ("serving_opp_in_sys", FLOAT),
    "in_system_reception_percentage": ("reception_in_sys_percentage", FLOAT),
    "dig_percentage": ("defense_dig_percentage", FLOAT),
    "good_block_touch_percentage": ("block_pos_tch_percentage", FLOAT),
}
TEAM_MATCH_STATS = {
    "season": INT,
    "match": STR,
    "match_id": INT,
    **_TEAM,
    "scope": ("type", STR),
    **_TEAM_NUMBERS,
}
ROSTER = {
    "team": STR,
    "person_id": ("id", INT),
    "person": ("fullName", STR),
    "role": STR,
    "position": STR,
    "jersey_number": ("jerseyNumber", INT),
    "height_inches": (_inches, INT),
    "college": ("collegeOrClub", STR),
    "title": STR,
}


def _asked(raw: Any, *names: str) -> dict[str, Any]:
    """The arguments of the request that every row of its answer belongs to."""
    stamp = request_of(raw)
    return {name: stamp.get(name) for name in names}


def _slug(path: Any) -> str | None:
    """The last part of a link."""
    return str(path or "").rsplit("/", 1)[-1] or None


def parse_lovb_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match, in the order of the season.

    Args:
        raw: The schedule page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_schedule
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_schedule

            df = parse_lovb_schedule(lovb_schedule(season=2027, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "season")
    return table([{**row, **asked} for row in nodes(raw, "games")], SCHEDULE, return_as_pandas)


def parse_lovb_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club, one table after the other.

    Args:
        raw: The standings page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_standings
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_standings

            df = parse_lovb_standings(lovb_standings(season=2027, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "season")
    rows = [
        {**row, **asked, "table": number}
        for number, block in enumerate(nodes(raw, "blocks"), start=1)
        for row in nodes(block, "standings")
    ]
    return table(rows, STANDINGS, return_as_pandas)


def parse_lovb_team_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club and scope: season totals, averages per set, and the best match in each statistic.

    Args:
        raw: The statistics page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_team_stats
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_team_stats

            df = parse_lovb_team_stats(lovb_team_stats(season=2027, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "season")
    return table([{**row, **asked} for row in nodes(raw, "teams.stats")], TEAM_STATS, return_as_pandas)


def parse_lovb_player_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player and scope: season totals and averages per set.

    Args:
        raw: The statistics page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_player_stats
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_player_stats

            df = parse_lovb_player_stats(lovb_player_stats(season=2027, return_parsed=False))
            print(df.shape)
    """
    asked, names = _asked(raw, "season"), at(raw, "players.athleteDisplayBySlug") or {}
    rows = []
    for row in nodes(raw, "players.stats"):
        shown = names.get(at(row, "athlete.slug")) or {}
        rows.append({**row, **asked, "player_name": shown.get("fullName"), "position": shown.get("positionDisplay")})
    return table(rows, PLAYER_STATS, return_as_pandas)


def parse_lovb_player_totals(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player and stage of the season (regular or postseason).

    Args:
        raw: The statistics page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_TOTALS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_player_totals
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_player_totals

            df = parse_lovb_player_totals(lovb_player_totals(season=2027, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "season")
    rows = [
        {**row, **counts, **asked, "stage": stage, "player_id": row.get("id"), "player": _slug(row.get("href"))}
        for row in nodes(raw, "totals.rows")
        for stage, counts in (row.get("totals") or {}).items()
        if isinstance(counts, dict)
    ]
    return table(rows, PLAYER_TOTALS, return_as_pandas)


def parse_lovb_player_match_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player; a playoff match with a golden set has the players of that set again.

    Args:
        raw: The match page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_MATCH_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_player_match_stats
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_player_match_stats

            raw = lovb_player_match_stats(match="261216-neb-atx", season=2027, return_parsed=False)
            df = parse_lovb_player_match_stats(raw)
            print(df.shape)
    """
    asked = _asked(raw, "season", "match")
    rows = [
        {**row, **asked, "part": part}
        for part, key in (("match", "mainMatch"), ("golden set", "goldenSet"))
        for row in nodes(raw, f"boxScore.{key}")
    ]
    return table(rows, PLAYER_MATCH_STATS, return_as_pandas)


def parse_lovb_team_match_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club and scope: the match, its average per set, and the season so far for comparison.

    Args:
        raw: The match page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_MATCH_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_team_match_stats
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_team_match_stats

            raw = lovb_team_match_stats(match="261216-neb-atx", season=2027, return_parsed=False)
            df = parse_lovb_team_match_stats(raw)
            print(df.shape)
    """
    asked = {**_asked(raw, "season", "match"), "match_id": at(raw, "gameId")}
    return table([{**row, **asked} for row in nodes(raw, "teamComparison")], TEAM_MATCH_STATS, return_as_pandas)


def parse_lovb_roster(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player, then one per coach.

    Args:
        raw: The roster page's data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROSTER` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import lovb_roster
            from sportsdataverse.volleyball.lovb_parsers import parse_lovb_roster

            df = parse_lovb_roster(lovb_roster(team="lovb-austin-volleyball", return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "team")
    rows = [
        {**row, **asked, "role": role}
        for role, key in (("player", "players"), ("coach", "coaches"))
        for row in nodes(raw, key)
    ]
    return table(rows, ROSTER, return_as_pandas)
