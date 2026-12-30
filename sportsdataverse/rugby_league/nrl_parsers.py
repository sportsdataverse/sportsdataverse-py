"""Parsers for the NRL site feeds (``nrl_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, STR, UTC, at, nodes, table, without

__all__ = [
    "parse_nrl_ladder",
    "parse_nrl_match_lineups",
    "parse_nrl_match_player_stats",
    "parse_nrl_match_team_stats",
    "parse_nrl_match_timeline",
    "parse_nrl_players",
    "parse_nrl_schedule",
    "parse_nrl_season_leaders",
]

SCHEDULE = {
    "competition_id": INT,
    "season": INT,
    "round": ("roundTitle", STR),
    "match_path": (lambda fixture: str(fixture.get("matchCentreUrl") or "").removeprefix("/draw/").strip("/"), STR),
    "kickoff": ("clock.kickOffTimeLong", UTC),
    "status": ("matchState", STR),
    "clock": ("clock.gameTime", STR),
    "home_team_id": ("homeTeam.teamId", INT),
    "home_team": ("homeTeam.nickName", STR),
    "home_score": ("homeTeam.score", INT),
    "away_team_id": ("awayTeam.teamId", INT),
    "away_team": ("awayTeam.nickName", STR),
    "away_score": ("awayTeam.score", INT),
    "venue": STR,
    "venue_city": ("venueCity", STR),
}

LADDER = {
    "competition_id": INT,
    "season": INT,
    "position": INT,
    "movement": STR,
    "team": ("teamNickname", STR),
    "played": ("stats.played", INT),
    "wins": ("stats.wins", INT),
    "draws": ("stats.drawn", INT),
    "losses": ("stats.lost", INT),
    "byes": ("stats.byes", INT),
    "points": ("stats.points", INT),
    "bonus_points": ("stats.bonus points", INT),
    "points_for": ("stats.points for", INT),
    "points_against": ("stats.points against", INT),
    "point_differential": ("stats.points difference", INT),
    "home_record": ("stats.home record", STR),
    "away_record": ("stats.away record", STR),
    "day_record": ("stats.day record", STR),
    "night_record": ("stats.night record", STR),
    "streak": ("stats.streak", STR),
    "form": ("stats.form", STR),
    "average_winning_margin": ("stats.average winning margin", FLOAT),
    "average_losing_margin": ("stats.average losing margin", FLOAT),
    "golden_point_games": ("stats.golden point", INT),
    "close_games": ("stats.close games", INT),
    "players_used": ("stats.players used", INT),
    "next_opponent_id": ("next.teamId", INT),
    "next_opponent": ("next.fullName", STR),
}

LINEUPS = {
    "match_id": INT,
    "home_away": STR,
    "team_id": INT,
    "team": STR,
    "player_id": ("playerId", INT),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "jersey": ("number", INT),
    "position": STR,
    "captain": ("isCaptain", BOOL),
}

TIMELINE = {
    "match_id": INT,
    "event_number": INT,
    "game_seconds": ("gameSeconds", INT),
    "type": STR,
    "title": STR,
    "description": STR,
    "team_id": (without("teamId", 0), INT),
    "player_id": ("playerId", INT),
    "off_player_id": ("offPlayerId", INT),
    "home_score": ("homeScore", INT),
    "away_score": ("awayScore", INT),
}

TEAM_STATS = {
    "match_id": INT,
    "home_away": STR,
    "team_id": INT,
    "team": STR,
    "stat_group": STR,
    "stat": ("title", STR),
    "stat_type": ("type", STR),
    "units": STR,
    "value": FLOAT,
    "numerator": INT,
    "denominator": INT,
    "leader": BOOL,
}

PLAYER_STATS = {
    "match_id": INT,
    "home_away": STR,
    "team_id": INT,
    "team": STR,
    "player_id": ("playerId", INT),
    "all_run_metres": ("allRunMetres", INT),
    "all_runs": ("allRuns", INT),
    "bomb_kicks": ("bombKicks", INT),
    "cross_field_kicks": ("crossFieldKicks", INT),
    "conversions": ("conversions", INT),
    "conversion_attempts": ("conversionAttempts", INT),
    "dummy_half_runs": ("dummyHalfRuns", INT),
    "dummy_half_run_metres": ("dummyHalfRunMetres", INT),
    "dummy_passes": ("dummyPasses", INT),
    "errors": ("errors", INT),
    "fantasy_points_total": ("fantasyPointsTotal", INT),
    "field_goals": ("fieldGoals", INT),
    "forced_drop_out_kicks": ("forcedDropOutKicks", INT),
    "forty_thirty_kicks": ("fortyThirtyKicks", INT),
    "forty_twenty_kicks": ("fortyTwentyKicks", INT),
    "goals": ("goals", INT),
    "goal_conversion_rate": ("goalConversionRate", FLOAT),
    "grubber_kicks": ("grubberKicks", INT),
    "handling_errors": ("handlingErrors", INT),
    "hit_ups": ("hitUps", INT),
    "hit_up_run_metres": ("hitUpRunMetres", INT),
    "ineffective_tackles": ("ineffectiveTackles", INT),
    "intercepts": ("intercepts", INT),
    "kicks": ("kicks", INT),
    "kicks_dead": ("kicksDead", INT),
    "kicks_defused": ("kicksDefused", INT),
    "kick_metres": ("kickMetres", INT),
    "kick_return_metres": ("kickReturnMetres", INT),
    "line_break_assists": ("lineBreakAssists", INT),
    "line_breaks": ("lineBreaks", INT),
    "line_engaged_runs": ("lineEngagedRuns", INT),
    "minutes_played": ("minutesPlayed", INT),
    "missed_tackles": ("missedTackles", INT),
    "offloads": ("offloads", INT),
    "offside_within_ten_metres": ("offsideWithinTenMetres", INT),
    "one_on_one_lost": ("oneOnOneLost", INT),
    "one_on_one_steal": ("oneOnOneSteal", INT),
    "one_point_field_goals": ("onePointFieldGoals", INT),
    "on_report": ("onReport", INT),
    "passes_to_run_ratio": ("passesToRunRatio", FLOAT),
    "passes": ("passes", INT),
    "play_the_ball_total": ("playTheBallTotal", INT),
    "play_the_ball_average_speed": ("playTheBallAverageSpeed", FLOAT),
    "penalties": ("penalties", INT),
    "points": ("points", INT),
    "penalty_goals": ("penaltyGoals", INT),
    "post_contact_metres": ("postContactMetres", INT),
    "receipts": ("receipts", INT),
    "ruck_infringements": ("ruckInfringements", INT),
    "send_offs": ("sendOffs", INT),
    "sin_bins": ("sinBins", INT),
    "stint_one_seconds": ("stintOne", INT),
    "tackle_breaks": ("tackleBreaks", INT),
    "tackle_efficiency": ("tackleEfficiency", FLOAT),
    "tackles_made": ("tacklesMade", INT),
    "tries": ("tries", INT),
    "try_assists": ("tryAssists", INT),
    "twenty_fifty_kicks": ("twentyFiftyKicks", INT),
    "twenty_forty_kicks": ("twentyFortyKicks", INT),
    "two_point_field_goals": ("twoPointFieldGoals", INT),
}

LEADERS = {
    "competition_id": INT,
    "season": INT,
    "leader_type": STR,
    "stat_group": STR,
    "stat_id": INT,
    "stat": STR,
    "leader_order": INT,
    "player_id": ("playerId", INT),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "team": ("teamNickName", STR),
    "value": FLOAT,
    "played": INT,
}

PLAYERS = {
    "competition_id": INT,
    "team_id": INT,
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "team": ("teamNickName", STR),
    "position": STR,
    "player_path": (lambda player: str(player.get("url") or "").split("/players/")[-1].strip("/"), STR),
}


def _selected(raw: Any) -> dict[str, Any]:
    """The competition and season the page answered for."""
    return {"competition_id": at(raw, "selectedCompetitionId"), "season": at(raw, "selectedSeasonId")}


def _sides(raw: Any) -> list[tuple[str, dict[str, Any]]]:
    """(feed key, row head) of a match's home and away team."""
    return [
        (
            f"{side}Team",
            {
                "match_id": at(raw, "matchId"),
                "home_away": side,
                "team_id": at(raw, f"{side}Team.teamId"),
                "team": at(raw, f"{side}Team.nickName"),
            },
        )
        for side in ("home", "away")
    ]


def parse_nrl_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match of a round.

    ``match_path`` is the argument the match functions take: competition slug, season, round slug and match slug.

    Args:
        raw: The ``draw`` page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_schedule
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_schedule

            df = parse_nrl_schedule(nrl_schedule(round=1, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table([{**fixture, **_selected(raw)} for fixture in nodes(raw, "fixtures")], SCHEDULE, return_as_pandas)


def parse_nrl_ladder(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club on the ladder.

    Args:
        raw: The ``ladder`` page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LADDER` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_ladder
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_ladder

            df = parse_nrl_ladder(nrl_ladder(season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [{**club, **_selected(raw), "position": i} for i, club in enumerate(nodes(raw, "positions"), 1)]
    return table(rows, LADDER, return_as_pandas)


def parse_nrl_match_lineups(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player named for a match.

    Args:
        raw: The match page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LINEUPS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_match_lineups
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_match_lineups

            raw = nrl_match_lineups(match_path="nrl-premiership/2026/round-1/knights-v-cowboys", return_parsed=False)
            df = parse_nrl_match_lineups(raw)
            print(df.shape)
    """
    return table(
        [{**player, **head} for key, head in _sides(raw) for player in nodes(raw, f"{key}.players")],
        LINEUPS,
        return_as_pandas,
    )


def _timeline_events(raw: Any) -> list[dict]:
    """The events of a match page, without the repeats and the clock times that are not real.

    NRL.com lists some made field goals twice (up to 2017), alike in time and score, and a match before 2013 has 0
    as the time of every event between kick-off and full time.
    """
    events: list[dict] = []
    field_goals: list[list] = []
    for event in nodes(raw, "timeline"):
        if event.get("type") in ("OnePointFieldGoal", "TwoPointFieldGoal"):
            goal = [event.get(k) for k in ("gameSeconds", "teamId", "playerId", "homeScore", "awayScore")]
            if goal in field_goals:
                continue
            field_goals.append(goal)
        if event.get("gameSeconds") == 0 and event.get("title") != "KICK OFF":
            event = {**event, "gameSeconds": None}
        events.append(event)
    return events


def parse_nrl_match_timeline(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event of a match.

    A made field goal that the page lists twice is one row. Before 2013 the page has event times only for
    kick-off and full time (``game_seconds`` is null on the rest) and names a player once per kind of event
    however often it happened. All scoring events of such a match carry one score, often below the final one.

    Args:
        raw: The match page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TIMELINE` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_match_timeline
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_match_timeline

            raw = nrl_match_timeline(match_path="nrl-premiership/2026/round-1/knights-v-cowboys", return_parsed=False)
            df = parse_nrl_match_timeline(raw)
            print(df.shape)
    """
    rows = [
        {**event, "match_id": at(raw, "matchId"), "event_number": i} for i, event in enumerate(_timeline_events(raw), 1)
    ]
    return table(rows, TIMELINE, return_as_pandas)


def parse_nrl_match_team_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team statistic per side of a match.

    A percentage built from a count also carries its numerator and denominator.

    Args:
        raw: The match page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_match_team_stats
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_match_team_stats

            raw = nrl_match_team_stats(match_path="nrl-premiership/2026/round-1/knights-v-cowboys", return_parsed=False)
            df = parse_nrl_match_team_stats(raw)
            print(df.shape)
    """
    rows = [
        {
            **{k: stat.get(k) for k in ("title", "type", "units")},
            **head,
            "stat_group": group.get("title"),
            **{k: at(stat, f"{side}Value.{k}") for k in ("value", "numerator", "denominator")},
            "leader": at(stat, f"{side}Value.isLeader"),
        }
        for side, (_, head) in zip(("home", "away"), _sides(raw), strict=True)
        for group in nodes(raw, "stats.groups")
        for stat in nodes(group, "stats")
    ]
    return table(rows, TEAM_STATS, return_as_pandas)


def parse_nrl_match_player_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player of a match, with the NRL's own statistics.

    Names and positions are in :func:`parse_nrl_match_lineups`; join on ``player_id``.

    Args:
        raw: The match page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_match_player_stats
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_match_player_stats

            raw = nrl_match_player_stats(match_path="nrl-premiership/2026/round-1/knights-v-cowboys", return_parsed=False)
            df = parse_nrl_match_player_stats(raw)
            print(df.shape)
    """
    rows = [{**player, **head} for key, head in _sides(raw) for player in nodes(raw, f"stats.players.{key}")]
    return table(rows, PLAYER_STATS, return_as_pandas)


def parse_nrl_season_leaders(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per leader per statistic of a season, players and clubs.

    The page lists the first five of each statistic. ``player_id`` is null for a club.

    Args:
        raw: The ``stats`` page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LEADERS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_season_leaders
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_season_leaders

            df = parse_nrl_season_leaders(nrl_season_leaders(season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {
            **leader,
            **_selected(raw),
            "leader_type": kind,
            "stat_group": section.get("title"),
            "stat_id": group.get("statId"),
            "stat": group.get("title"),
            "leader_order": i,
            "playerId": leader.get("playerId") or None,
        }
        for kind in ("player", "team")
        for section in nodes(raw, f"{kind}Stats")
        for group in nodes(section, "groups")
        for i, leader in enumerate(nodes(group, "leaders"), 1)
    ]
    return table(rows, LEADERS, return_as_pandas)


def parse_nrl_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player in a club's squad.

    The page gives no player id, only the address of the player page.

    Args:
        raw: The ``players`` page data.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYERS` columns.

    Example:
        Quick start::

            from sportsdataverse.rugby_league import nrl_players
            from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_players

            df = parse_nrl_players(nrl_players(team_id=500003, return_parsed=False))
            print(df.shape)
    """
    head = {"competition_id": at(raw, "selectedCompetitionId"), "team_id": at(raw, "selectedTeamId")}
    rows = [{**p, **head} for group in nodes(raw, "profileGroups") for p in nodes(group, "profiles")]
    return table(rows, PLAYERS, return_as_pandas)
