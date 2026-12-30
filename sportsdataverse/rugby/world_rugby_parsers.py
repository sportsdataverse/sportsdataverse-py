"""Parsers for the World Rugby API (``world_rugby_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, UTC, at, nodes, table
from sportsdataverse.dl_utils import underscore

__all__ = [
    "parse_world_rugby_event_squad",
    "parse_world_rugby_event_standings",
    "parse_world_rugby_events",
    "parse_world_rugby_match_lineups",
    "parse_world_rugby_match_stats",
    "parse_world_rugby_match_timeline",
    "parse_world_rugby_matches",
    "parse_world_rugby_player",
    "parse_world_rugby_rankings",
]


def _pair(node: Any, path: str) -> list[tuple[int, dict[str, Any]]]:
    """The home (0) and away (1) entries at ``path``; a side not known yet is left out, without moving the other."""
    found = at(node, path)
    return [(i, e) for i, e in enumerate(found[:2] if isinstance(found, list) else []) if isinstance(e, dict)]


def _team(side: int, path: str) -> Any:
    """A column source: ``path`` of a match's home (0) or away (1) team."""

    def value(match: dict[str, Any]) -> Any:
        return at(dict(_pair(match, "teams")).get(side), path)

    return value


def _score(side: int) -> Any:
    def value(match: dict[str, Any]) -> Any:
        scores = match.get("scores")
        return scores[side] if isinstance(scores, list) and len(scores) > side else None

    return value


def _side(index: Any) -> str | None:
    return {0: "home", 1: "away"}.get(index)


RANKINGS = {
    "ranking": ("label", STR),
    "effective_date": DATE,
    "position": ("pos", INT),
    "previous_position": ("previousPos", INT),
    "team_id": ("team.id", STR),
    "team_name": ("team.name", STR),
    "team_abbreviation": ("team.abbreviation", STR),
    "points": ("pts", FLOAT),
    "previous_points": ("previousPts", FLOAT),
}

MATCHES = {
    "match_id": ("matchId", STR),
    "event_id": (lambda match: at((nodes(match, "events") or [{}])[0], "id"), STR),
    "event_name": (lambda match: at((nodes(match, "events") or [{}])[0], "label"), STR),
    "sport": STR,
    "competition": STR,
    "description": STR,
    "event_phase": ("eventPhase", STR),
    "match_date": ("time.label", DATE),
    "kickoff": ("time.millis", UTC),
    "status": STR,
    "home_team_id": (_team(0, "id"), STR),
    "home_team_name": (_team(0, "name"), STR),
    "home_team_abbreviation": (_team(0, "abbreviation"), STR),
    "home_score": (_score(0), INT),
    "away_team_id": (_team(1, "id"), STR),
    "away_team_name": (_team(1, "name"), STR),
    "away_team_abbreviation": (_team(1, "abbreviation"), STR),
    "away_score": (_score(1), INT),
    "outcome": STR,
    "venue_id": ("venue.id", STR),
    "venue_name": ("venue.name", STR),
    "venue_city": ("venue.city", STR),
    "venue_country": ("venue.country", STR),
    "attendance": INT,
}

_PLAYER = {
    "player_id": ("player.id", STR),
    "player_name": ("player.name.display", STR),
}

LINEUPS = {
    "match_id": STR,
    "home_away": STR,
    "team_id": STR,
    "team_name": STR,
    **_PLAYER,
    "jersey": ("number", INT),
    "position": STR,
    "position_label": ("positionLabel", STR),
    "lineup_order": ("order", INT),
    "captain": BOOL,
    "replacement": ("player.isReplacement", BOOL),
    "caps": ("player.caps", INT),
    "birth_date": ("player.dob.label", DATE),
    "country": ("player.country", STR),
    "height": ("player.height", INT),
    "weight": ("player.weight", INT),
}

TIMELINE = {
    "match_id": STR,
    "event_number": INT,
    "phase": STR,
    "clock_seconds": ("time.secs", INT),
    "clock": ("time.label", STR),
    "type": STR,
    "type_label": ("typeLabel", STR),
    "group": STR,
    "points": INT,
    "home_away": STR,
    "team_id": STR,
    "team_name": STR,
    "player_id": ("playerId", STR),
}

MATCH_STATS = {
    "match_id": STR,
    "home_away": STR,
    "team_id": STR,
    "team_name": STR,
    **_PLAYER,
    "jersey": ("number", INT),
    "position_label": ("positionLabel", STR),
    "stat": STR,
    "value": FLOAT,
}

EVENTS = {
    "event_id": ("id", STR),
    "event_name": ("label", STR),
    "sport": STR,
    "abbreviation": ("abbr", STR),
    "start_date": ("start.label", DATE),
    "end_date": ("end.label", DATE),
    "status": ("eventStatus.eventStatusName", STR),
}

EVENT_STANDINGS = {
    "event_id": STR,
    "table": STR,
    "position": ("positionLabel", STR),
    "team_id": ("team.id", STR),
    "team_name": ("team.name", STR),
    "team_abbreviation": ("team.abbreviation", STR),
    "played": INT,
    "won": INT,
    "drawn": INT,
    "lost": INT,
    "points_for": ("pointsFor", INT),
    "points_against": ("pointsAgainst", INT),
    "tries_for": ("triesFor", INT),
    "tries_against": ("triesAgainst", INT),
    "bonus_points": ("bonusPoints", INT),
    "points": INT,
}

EVENT_SQUAD = {
    "event_id": STR,
    "team_id": STR,
    "team_name": STR,
    **_PLAYER,
    "jersey": ("number", INT),
    "position": STR,
    "position_label": ("positionLabel", STR),
    "birth_date": ("player.dob.label", DATE),
    "height": ("player.height", INT),
    "weight": ("player.weight", INT),
    "debut_date": ("history.debut.label", DATE),
    "matches": ("history.matches", INT),
}

PLAYER = {
    "player_id": ("id", STR),
    "player_name": ("name.display", STR),
    "first_name": ("name.first.official", STR),
    "last_name": ("name.last.official", STR),
    "country": STR,
    "gender": STR,
    "birth_date": ("dob.label", DATE),
    "height": INT,
    "weight": INT,
    "first_match_date": ("firstMatch.label", DATE),
    "last_match_date": ("lastMatch.label", DATE),
}


def _with_sides(raw: Any, path: str) -> list[dict[str, Any]]:
    """The two entries at ``path`` (home first), each with its match and team."""
    match = at(raw, "match")
    return [
        {
            **entry,
            "match_id": at(match, "matchId"),
            "home_away": _side(i),
            "team_id": _team(i, "id")(match or {}),
            "team_name": _team(i, "name")(match or {}),
        }
        for i, entry in _pair(raw, path)
    ]


def parse_world_rugby_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team in the World Rugby rankings.

    ``effective_date`` is the date the table took effect, which can differ from the date asked for.

    Args:
        raw: The ``rankings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RANKINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_rankings
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_rankings

            df = parse_world_rugby_rankings(world_rugby_rankings(return_parsed=False))
            print(df.shape)
    """
    head = {"label": at(raw, "label"), "effective_date": at(raw, "effective.label")}
    return table([{**entry, **head} for entry in nodes(raw, "entries")], RANKINGS, return_as_pandas)


def parse_world_rugby_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match.

    ``outcome`` is ``"A"`` when the home team won, ``"B"`` when the away team did.

    Args:
        raw: A ``match`` list or an event's ``schedule``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MATCHES` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_matches
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_matches

            raw = world_rugby_matches(end_date="2026-11-22", sport="mru", start_date="2026-11-20", return_parsed=False)
            df = parse_world_rugby_matches(raw)
            print(df.shape)
    """
    event = at(raw, "event")
    rows = nodes(raw, "content") or [
        {**match, "events": match.get("events") or [event]} for match in nodes(raw, "matches")
    ]
    return table(rows, MATCHES, return_as_pandas)


def parse_world_rugby_match_lineups(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player named for a match.

    Args:
        raw: The match ``summary`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LINEUPS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_match_lineups
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_match_lineups

            raw = world_rugby_match_lineups(match_id="9cc660b2-da6d-432e-95c2-6826b9119d22", return_parsed=False)
            df = parse_world_rugby_match_lineups(raw)
            print(df.shape)
    """
    rows = [
        {
            **{k: side[k] for k in ("match_id", "home_away", "team_id", "team_name")},
            **player,
            "captain": player_id in captains,
        }
        for side in _with_sides(raw, "teams")
        for captains in [at(side, "teamList.captainIds") or []]
        for player in nodes(side, "teamList.list")
        for player_id in [at(player, "player.id")]
    ]
    return table(rows, LINEUPS, return_as_pandas)


def parse_world_rugby_match_timeline(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event of a match: scores, cards, substitutions, period changes.

    Args:
        raw: The match ``timeline`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TIMELINE` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_match_timeline
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_match_timeline

            raw = world_rugby_match_timeline(match_id="9cc660b2-da6d-432e-95c2-6826b9119d22", return_parsed=False)
            df = parse_world_rugby_match_timeline(raw)
            print(df.shape)
    """
    match = at(raw, "match") or {}
    teams = dict(_pair(match, "teams"))
    rows = []
    for i, play in enumerate(nodes(raw, "timeline"), 1):
        # A boolean is not a team index, even though False and True compare equal to 0 and 1.
        index = play.get("teamIndex")
        if isinstance(index, bool) or not isinstance(index, int):
            index = None
        team = teams.get(index, {}) if index is not None else {}
        rows.append(
            {
                **play,
                "match_id": at(match, "matchId"),
                "event_number": i,
                "home_away": _side(index),
                "team_id": team.get("id"),
                "team_name": team.get("name"),
            }
        )
    return table(rows, TIMELINE, return_as_pandas)


def parse_world_rugby_match_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per statistic per team and per player of a match.

    A team total has no player. A statistic nobody recorded is absent, not zero.

    Args:
        raw: The match ``stats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MATCH_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_match_stats
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_match_stats

            raw = world_rugby_match_stats(match_id="9cc660b2-da6d-432e-95c2-6826b9119d22", return_parsed=False)
            df = parse_world_rugby_match_stats(raw)
            print(df.shape)
    """
    rows = [
        {**side, **player, "stat": underscore(name), "value": value}
        for side in _with_sides(raw, "teamStats")
        for player in [{"stats": side.get("stats")}, *nodes(side, "playerStats")]
        for name, value in (player.get("stats") or {}).items()
    ]
    return table(rows, MATCH_STATS, return_as_pandas)


def parse_world_rugby_events(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per competition or tour in World Rugby's calendar.

    Args:
        raw: The ``event`` list.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_events
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_events

            df = parse_world_rugby_events(world_rugby_events(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "content"), EVENTS, return_as_pandas)


def parse_world_rugby_event_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team per pool or table of an event.

    Args:
        raw: The event ``standings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENT_STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_event_standings
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_event_standings

            raw = world_rugby_event_standings(event_id="795ee1f0-cbee-4c72-b0b2-aadf1546a18e", return_parsed=False)
            df = parse_world_rugby_event_standings(raw)
            print(df.shape)
    """
    rows = [
        {**entry, "event_id": at(raw, "event.id"), "table": pool.get("shortLabel") or pool.get("label")}
        for pool in nodes(raw, "tables")
        for entry in nodes(pool, "entries")
    ]
    return table(rows, EVENT_STANDINGS, return_as_pandas)


def parse_world_rugby_event_squad(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player in a team's squad for an event.

    Args:
        raw: The event ``squad`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENT_SQUAD` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_event_squad
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_event_squad

            raw = world_rugby_event_squad(event_id="795ee1f0-cbee-4c72-b0b2-aadf1546a18e", team_id="52", return_parsed=False)
            df = parse_world_rugby_event_squad(raw)
            print(df.shape)
    """
    head = {"event_id": at(raw, "event.id"), "team_id": at(raw, "team.id"), "team_name": at(raw, "team.name")}
    return table([{**player, **head} for player in nodes(raw, "players")], EVENT_SQUAD, return_as_pandas)


def parse_world_rugby_player(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: a player's biography.

    Args:
        raw: The ``player`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby import world_rugby_player
            from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_player

            raw = world_rugby_player(player_id="8fd4b914-3b34-47f0-b0f7-4d668337f1f7", return_parsed=False)
            df = parse_world_rugby_player(raw)
            print(df.shape)
    """
    rows = [raw] if isinstance(raw, dict) and raw.get("id") else []
    return table(rows, PLAYER, return_as_pandas)
