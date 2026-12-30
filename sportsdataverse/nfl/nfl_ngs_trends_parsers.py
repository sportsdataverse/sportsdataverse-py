"""Parsers for the Next Gen Stats trends routes of ``api.nfl.com`` (``nfl_ngs_trends_*``)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, STRS, UTC, nodes, table

__all__ = [
    "parse_nfl_ngs_trends_coaches",
    "parse_nfl_ngs_trends_insights",
    "parse_nfl_ngs_trends_league_changes",
    "parse_nfl_ngs_trends_league_tendencies",
    "parse_nfl_ngs_trends_metric_teams",
    "parse_nfl_ngs_trends_playoff_odds",
    "parse_nfl_ngs_trends_similar_teams",
    "parse_nfl_ngs_trends_team_games",
    "parse_nfl_ngs_trends_team_metric_history",
    "parse_nfl_ngs_trends_team_season",
    "parse_nfl_ngs_trends_team_tendencies",
    "parse_nfl_ngs_trends_team_timeline",
    "parse_nfl_ngs_trends_weekly_epa",
]

_UNITS = ("offense", "defense")

_THROUGH = {"season": ("_top.season", INT), "through_week": ("_top.throughWeek", INT)}
_TEAM = {"team_id": ("teamId", STR), "team_smart_id": ("smartId", STR), "team": ("teamAbbr", STR)}
_TOP_TEAM = {"team_id": ("_top.teamId", STR), "team_smart_id": ("_top.smartId", STR), "team": ("_top.teamAbbr", STR)}
_USAGE = {
    "play_count": ("playCount", INT),
    "eligible_play_count": ("eligiblePlayCount", INT),
    "frequency": FLOAT,
    "rank": INT,
    "percentile": INT,
}
_RATES = {
    "avg_epa": ("avgEPA", FLOAT),
    "success_rate": ("successRate", FLOAT),
    "explosive_rate": ("explosiveRate", FLOAT),
}


def _game(prefix: str = "gameInfo.") -> dict[str, Any]:
    """The columns of a game, from one team's side."""
    return {
        "game_id": (f"{prefix}gameId", INT),
        "game_date": (f"{prefix}gameDate", DATE),
        "game_state": (f"{prefix}gameState", STR),
        "home_away": (f"{prefix}gameLocation", STR),
        "opponent_id": (f"{prefix}opponentTeamId", STR),
        "opponent_smart_id": (f"{prefix}opponentId", STR),
        "opponent": (f"{prefix}opponentTeamAbbr", STR),
        "result": (f"{prefix}result", STR),
        "team_points": (f"{prefix}teamTotalPoints", INT),
        "opponent_points": (f"{prefix}opponentTotalPoints", INT),
    }


_EPA = {
    "offense_epa": ("stats.totalOffenseEPA", FLOAT),
    "offense_pass_epa": ("stats.totalOffensePassEPA", FLOAT),
    "offense_rush_epa": ("stats.totalOffenseRushEPA", FLOAT),
    "defense_epa": ("stats.totalDefenseEPA", FLOAT),
    "defense_pass_epa": ("stats.totalDefensePassEPA", FLOAT),
    "defense_rush_epa": ("stats.totalDefenseRushEPA", FLOAT),
    "net_epa": ("stats.totalNetEPA", FLOAT),
}

LEAGUE_TENDENCIES = {
    "metric": STR,
    "season": INT,
    "frequency": FLOAT,
    "avg_seconds_between_plays": ("avgSecondsBetweenPlays", FLOAT),
}

LEAGUE_CHANGES = {
    **_THROUGH,
    "metric": STR,
    "one_year_change": ("yearOverYear", FLOAT),
    "three_year_change": ("threeYear", FLOAT),
    "five_year_change": ("fiveYear", FLOAT),
    "since_first_season_change": ("ngsHistory", FLOAT),
    "one_year_start_season": ("_top.yoyStartSeason", INT),
    "three_year_start_season": ("_top.threeYearStartSeason", INT),
    "five_year_start_season": ("_top.fiveYearStartSeason", INT),
    "first_season": ("_top.ngsHistoryStartSeason", INT),
}

METRIC_TEAMS = {
    **_THROUGH,
    "metric": ("_top.metric", STR),
    "unit": ("_top.unit", STR),
    **_TEAM,
    "conference_seed": ("conferenceSeed", INT),
    **_USAGE,
    **_RATES,
    "league_frequency": ("_top.leagueAverages.frequency", FLOAT),
    "league_avg_epa": ("_top.leagueAverages.avgEPA", FLOAT),
    "league_success_rate": ("_top.leagueAverages.successRate", FLOAT),
    "league_explosive_rate": ("_top.leagueAverages.explosiveRate", FLOAT),
}

TEAM_METRIC_HISTORY = {
    "season": INT,
    "through_week": ("throughWeek", INT),
    "metric": ("_top.metric", STR),
    "unit": ("_top.unit", STR),
    **_TOP_TEAM,
    "conference_seed": ("conferenceSeed", INT),
    **_USAGE,
    **_RATES,
}

WEEKLY_EPA = {
    "season": ("_top.season", INT),
    "week": INT,
    "team_id": ("_team.teamId", STR),
    "team_smart_id": ("_team.smartId", STR),
    "team": ("_team.teamAbbr", STR),
    "conference": ("_team.conferenceAbbr", STR),
    "division": ("_team.divisionAbbr", STR),
    "bye_week": ("gameInfo.byeWeek", BOOL),
    **_game(),
    **_EPA,
    "season_point_differential": ("seasonToDate.scoreDifferential", INT),
    "season_point_differential_rank": ("seasonToDate.scoreDifferentialRank", INT),
    "season_offense_epa": ("seasonToDate.totalOffenseEPA", FLOAT),
    "season_offense_epa_rank": ("seasonToDate.totalOffenseEPARank", INT),
    "season_defense_epa": ("seasonToDate.totalDefenseEPA", FLOAT),
    "season_defense_epa_rank": ("seasonToDate.totalDefenseEPARank", INT),
    "season_net_epa": ("seasonToDate.totalNetEPA", FLOAT),
    "season_net_epa_rank": ("seasonToDate.totalNetEPARank", INT),
    "season_net_epa_rank_change": ("seasonToDate.totalNetEPARankChange", INT),
}

_PLAYOFFS = {
    "projected_wins": ("playoffs.projectedWins", FLOAT),
    "playoff_probability": ("playoffs.playoffProbability", FLOAT),
    "playoff_leverage": ("playoffs.playoffLeverage", FLOAT),
    "division_win_probability": ("playoffs.divisionWinProbability", FLOAT),
    "first_seed_probability": ("playoffs.seedOneProbability", FLOAT),
    "first_pick_probability": ("playoffs.firstPickProbability", FLOAT),
}

PLAYOFF_ODDS = {
    **_THROUGH,
    **_TEAM,
    "conference": STR,
    "division": STR,
    "conference_seed": ("conferenceSeed", INT),
    "division_seed": ("divisionSeed", INT),
    "record": ("stats.currentRecord", STR),
    **_PLAYOFFS,
    **_game("playoffs.gameInfo."),
    "points_per_game": ("stats.pointsPerGame", FLOAT),
    "points_per_game_rank": ("stats.pointsPerGameRank", INT),
    "yards_per_game": ("stats.yardsPerGame", FLOAT),
    "yards_per_game_rank": ("stats.yardsPerGameRank", INT),
    "avg_offense_epa": ("stats.avgOffenseEPA", FLOAT),
    "avg_offense_epa_rank": ("stats.avgOffenseEPARank", INT),
    "opponent_points_per_game": ("stats.oppPointsPerGame", FLOAT),
    "opponent_points_per_game_rank": ("stats.oppPointsPerGameRank", INT),
    "opponent_yards_per_game": ("stats.oppYardsPerGame", FLOAT),
    "opponent_yards_per_game_rank": ("stats.oppYardsPerGameRank", INT),
    "avg_defense_epa": ("stats.avgDefenseEPA", FLOAT),
    "avg_defense_epa_rank": ("stats.avgDefenseEPARank", INT),
}

TEAM_SEASON = {
    "season": INT,
    "through_week": ("throughWeek", INT),
    **_TEAM,
    "games_played": ("stats.gamesPlayed", INT),
    **_PLAYOFFS,
    "offensive_plays": ("stats.offensivePlays", INT),
    "called_passing_plays": ("stats.calledPassingPlays", INT),
    "called_rushing_plays": ("stats.calledRushingPlays", INT),
    "points": ("stats.totalPoints", INT),
    "points_per_game": ("stats.pointsPerGame", FLOAT),
    "points_per_game_rank": ("stats.pointsPerGameRank", INT),
    "points_per_game_percentile": ("stats.pointsPerGamePercentile", INT),
    "yards": ("stats.totalYards", INT),
    "yards_per_game": ("stats.yardsPerGame", FLOAT),
    "yards_per_game_rank": ("stats.yardsPerGameRank", INT),
    "yards_per_game_percentile": ("stats.yardsPerGamePercentile", INT),
    "offense_epa": ("stats.totalOffenseEPA", FLOAT),
    "avg_offense_epa": ("stats.avgOffenseEPA", FLOAT),
    "avg_offense_epa_rank": ("stats.avgOffenseEPARank", INT),
    "avg_offense_epa_percentile": ("stats.avgOffenseEPAPercentile", INT),
    "avg_offense_pass_epa": ("stats.avgOffensePassEPA", FLOAT),
    "avg_offense_rush_epa": ("stats.avgOffenseRushEPA", FLOAT),
    "defensive_plays": ("stats.defensivePlays", INT),
    "opponent_called_passing_plays": ("stats.oppCalledPassingPlays", INT),
    "opponent_called_rushing_plays": ("stats.oppCalledRushingPlays", INT),
    "points_allowed": ("stats.totalPointsAllowed", INT),
    "opponent_points_per_game": ("stats.oppPointsPerGame", FLOAT),
    "opponent_points_per_game_rank": ("stats.oppPointsPerGameRank", INT),
    "opponent_points_per_game_percentile": ("stats.oppPointsPerGamePercentile", INT),
    "yards_allowed": ("stats.totalYardsAllowed", INT),
    "opponent_yards_per_game": ("stats.oppYardsPerGame", FLOAT),
    "opponent_yards_per_game_rank": ("stats.oppYardsPerGameRank", INT),
    "opponent_yards_per_game_percentile": ("stats.oppYardsPerGamePercentile", INT),
    "defense_epa": ("stats.totalDefenseEPA", FLOAT),
    "avg_defense_epa": ("stats.avgDefenseEPA", FLOAT),
    "avg_defense_epa_rank": ("stats.avgDefenseEPARank", INT),
    "avg_defense_epa_percentile": ("stats.avgDefenseEPAPercentile", INT),
    "avg_defense_pass_epa": ("stats.avgDefensePassEPA", FLOAT),
    "avg_defense_rush_epa": ("stats.avgDefenseRushEPA", FLOAT),
    "point_differential": ("stats.pointDifferential", INT),
    "point_differential_rank": ("stats.pointDifferentialRank", INT),
}


def _either(*keys: str) -> Any:
    """A column source: the first of ``keys`` the row has (the feed renames a rate by the side of the ball)."""
    return lambda row: next((row[k] for k in keys if k in row), None)


TEAM_TENDENCIES = {
    **_THROUGH,
    **_TOP_TEAM,
    "unit": ("_unit", STR),
    "metric": ("_metric", STR),
    "identity_rank": ("_identity", INT),
    **_USAGE,
    "avg_epa": (_either("avgOffenseEPA", "avgDefenseEPA"), FLOAT),
    "success_rate": (_either("successRate", "successRateAllowed"), FLOAT),
    "explosive_rate": (_either("explosiveRate", "explosiveRateAllowed"), FLOAT),
    "avg_seconds_between_plays": ("avgSecondsBetweenPlays", FLOAT),
    "league_frequency": ("leagueAverageFrequency", FLOAT),
}

SIMILAR_TEAMS = {
    **_THROUGH,
    **_TOP_TEAM,
    "unit": ("_unit", STR),
    "similar_season": ("teamSeason", INT),
    "similar_team_id": ("teamId", STR),
    "similar_team_smart_id": ("smartId", STR),
    "similar_team": ("teamAbbr", STR),
    "similarity_score": ("similarityScore", FLOAT),
}

TEAM_GAMES = {
    "season": ("_top.season", INT),
    "week": INT,
    **_TOP_TEAM,
    "bye_week": ("gameInfo.byeWeek", BOOL),
    **_game(),
    "offensive_plays": ("stats.offensivePlays", INT),
    **_EPA,
    "success_rate": ("stats.successRate", FLOAT),
    "pass_success_rate": ("stats.passSuccessRate", FLOAT),
    "rush_success_rate": ("stats.rushSuccessRate", FLOAT),
    "explosive_rate": ("stats.explosiveRate", FLOAT),
    "explosive_plays": ("stats.explosivePlays", INT),
    "opponent_success_rate": ("stats.opponentSuccessRate", FLOAT),
    "opponent_pass_success_rate": ("stats.opponentPassSuccessRate", FLOAT),
    "opponent_rush_success_rate": ("stats.opponentRushSuccessRate", FLOAT),
    "opponent_explosive_rate": ("stats.opponentExplosiveRate", FLOAT),
}

TEAM_TIMELINE = {
    "season": ("_season", INT),
    **_TOP_TEAM,
    "unit": ("_unit", STR),
    "date": DATE,
    "text": STR,
}


def _headshot(row: dict[str, Any]) -> Any:
    """The picture's address; the feed leaves a ``{formatInstructions}`` slot for a size."""
    url = row.get("headshot")
    return url.replace("{formatInstructions}/", "") if isinstance(url, str) else url


COACHES = {
    "team_id": ("teamId", STR),
    "team_smart_id": ("teamSmartId", STR),
    "team": ("teamAbbr", STR),
    "coach_id": ("smartId", STR),
    "coach": ("fullName", STR),
    "role": STR,
    "head_coach": ("headCoach", BOOL),
    "offensive_coordinator": ("offensiveCoordinator", BOOL),
    "defensive_coordinator": ("defensiveCoordinator", BOOL),
    "offense_play_caller": ("offensePlayCaller", BOOL),
    "defense_play_caller": ("defensePlayCaller", BOOL),
    "experience": INT,
    "college": STR,
    "slug": STR,
    "headshot": (_headshot, STR),
    "published_at": ("publishDate", UTC),
    "updated_at": ("lastUpdated", UTC),
}


def _person(prefix: str, name: str) -> dict[str, Any]:
    """An insight's subject: the same fields twice, ``nflId`` for the first player and ``secondNflId``."""

    def key(field: str) -> str:
        return f"second{field[0].upper()}{field[1:]}" if prefix else field

    return {
        f"{prefix}nfl_id": (key("nflId"), INT),
        f"{prefix}player": (key("playerName"), STR),
        f"{prefix}gsis_id": (key("gsisId"), STR),
        f"{prefix}position": (key("position"), STR),
        f"{prefix}jersey_number": (key("jerseyNumber"), INT),
        f"{prefix}team_id": (key("teamId"), STR),
        f"{prefix}{name}": (key("teamAbbr"), STR),
    }


INSIGHTS = {
    "insight_id": ("id", STR),
    "season": INT,
    "season_type": ("seasonType", STR),
    "week": INT,
    "date": DATE,
    "game_id": ("gameId", INT),
    **_person("", "team"),
    **_person("second_", "team"),
    "title": STR,
    "note_1": ("subNote1", STR),
    "note_2": ("subNote2", STR),
    "note_3": ("subNote3", STR),
    "tags": STRS,
    "image_url": ("imageUrl", STR),
}


def _rows(raw: Any, path: str) -> Iterator[dict[str, Any]]:
    """The objects at ``path``, each with the whole answer under ``_top``."""
    return ({**row, "_top": raw} for row in nodes(raw, path))


def _team_weeks(raw: Any) -> Iterator[dict[str, Any]]:
    for team in nodes(raw, "teams"):
        for week in nodes(team, "weeks"):
            yield {**week, "_top": raw, "_team": team}


def _tendencies(raw: Any) -> Iterator[dict[str, Any]]:
    for unit in _UNITS:
        for side in nodes(raw, f"tendencies.{unit}"):
            listed = side.get("identity")
            identity = listed if isinstance(listed, list) else []
            for metric, row in side.items():
                if isinstance(row, dict):
                    place = identity.index(metric) + 1 if metric in identity else None
                    yield {**row, "_top": raw, "_unit": unit, "_metric": metric, "_identity": place}


def _similar(raw: Any) -> Iterator[dict[str, Any]]:
    for unit in _UNITS:
        for row in _rows(raw, f"similarTeamsCurrent.{unit}"):
            yield {**row, "_unit": unit}


def _timeline(raw: Any) -> Iterator[dict[str, Any]]:
    for season in nodes(raw, "seasons"):
        for unit in _UNITS:
            for item in nodes(season, unit):
                yield {**item, "_top": raw, "_season": season.get("season"), "_unit": unit}


def parse_nfl_ngs_trends_league_tendencies(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tendency and season: how often the league did it.

    Args:
        raw: What ``nfl_ngs_trends_league_tendencies()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_league_tendencies
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_league_tendencies

            raw = nfl_ngs_trends_league_tendencies(season=2025, return_parsed=False)
            df = parse_nfl_ngs_trends_league_tendencies(raw)
            print(df.shape)
    """
    return table(nodes(raw, "tendencies"), LEAGUE_TENDENCIES, return_as_pandas)


def parse_nfl_ngs_trends_league_changes(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tendency: how far the league has moved over one, three and five years, and since 2018.

    Args:
        raw: What ``nfl_ngs_trends_league_changes()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_league_changes
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_league_changes

            df = parse_nfl_ngs_trends_league_changes(nfl_ngs_trends_league_changes(season=2025, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw, "summary"), LEAGUE_CHANGES, return_as_pandas)


def parse_nfl_ngs_trends_metric_teams(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team for one tendency and season, beside the league's averages.

    Args:
        raw: What ``nfl_ngs_trends_metric_teams()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_metric_teams
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_metric_teams

            raw = nfl_ngs_trends_metric_teams(metric="motion", season=2025, return_parsed=False)
            df = parse_nfl_ngs_trends_metric_teams(raw)
            print(df.shape)
    """
    return table(_rows(raw, "teams"), METRIC_TEAMS, return_as_pandas)


def parse_nfl_ngs_trends_team_metric_history(
    raw: Any, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """One row per season, oldest first, for one team and tendency.

    Args:
        raw: What ``nfl_ngs_trends_team_metric_history()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_team_metric_history
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_team_metric_history

            raw = nfl_ngs_trends_team_metric_history(metric="motion", team_id="0610", return_parsed=False)
            df = parse_nfl_ngs_trends_team_metric_history(raw)
            print(df.shape)
    """
    rows = sorted(_rows(raw, "seasons"), key=lambda r: str(r.get("season")))
    return table(rows, TEAM_METRIC_HISTORY, return_as_pandas)


def parse_nfl_ngs_trends_weekly_epa(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team and week, byes included: the game, its expected points and the season's ranks after it.

    Args:
        raw: What ``nfl_ngs_trends_weekly_epa()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_weekly_epa
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_weekly_epa

            df = parse_nfl_ngs_trends_weekly_epa(nfl_ngs_trends_weekly_epa(season=2025, return_parsed=False))
            print(df.shape)
    """
    return table(_team_weeks(raw), WEEKLY_EPA, return_as_pandas)


def parse_nfl_ngs_trends_playoff_odds(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team: seeds, playoff odds, the game they turn on and the season's averages.

    Args:
        raw: What ``nfl_ngs_trends_playoff_odds()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_playoff_odds
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_playoff_odds

            df = parse_nfl_ngs_trends_playoff_odds(nfl_ngs_trends_playoff_odds(season=2025, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw, "teams"), PLAYOFF_ODDS, return_as_pandas)


def parse_nfl_ngs_trends_team_season(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: a team's season totals, averages and ranks.

    Args:
        raw: What ``nfl_ngs_trends_team_season()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_team_season
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_team_season

            raw = nfl_ngs_trends_team_season(season=2025, team_id="0610", return_parsed=False)
            df = parse_nfl_ngs_trends_team_season(raw)
            print(df.shape)
    """
    rows = [raw] if isinstance(raw, dict) and isinstance(raw.get("stats"), dict) else []
    return table(rows, TEAM_SEASON, return_as_pandas)


def parse_nfl_ngs_trends_team_tendencies(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tendency of a team's season, offense then defense.

    Args:
        raw: What ``nfl_ngs_trends_team_tendencies()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_team_tendencies
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_team_tendencies

            raw = nfl_ngs_trends_team_tendencies(season=2025, team_id="0610", return_parsed=False)
            df = parse_nfl_ngs_trends_team_tendencies(raw)
            print(df.shape)
    """
    return table(_tendencies(raw), TEAM_TENDENCIES, return_as_pandas)


def parse_nfl_ngs_trends_similar_teams(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team whose tendencies are closest, for the offense and the defense.

    Args:
        raw: What ``nfl_ngs_trends_similar_teams()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_similar_teams
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_similar_teams

            raw = nfl_ngs_trends_similar_teams(season=2025, team_id="0610", return_parsed=False)
            df = parse_nfl_ngs_trends_similar_teams(raw)
            print(df.shape)
    """
    return table(_similar(raw), SIMILAR_TEAMS, return_as_pandas)


def parse_nfl_ngs_trends_team_games(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per week of a team's season, the bye included: the game, its expected points and success rates.

    Args:
        raw: What ``nfl_ngs_trends_team_games()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_team_games
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_team_games

            raw = nfl_ngs_trends_team_games(season=2025, team_id="0610", return_parsed=False)
            df = parse_nfl_ngs_trends_team_games(raw)
            print(df.shape)
    """
    return table(_rows(raw, "weeks"), TEAM_GAMES, return_as_pandas)


def parse_nfl_ngs_trends_team_timeline(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per dated note on a team: signings, trades, coaching and scheme changes.

    Args:
        raw: What ``nfl_ngs_trends_team_timeline()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_team_timeline
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_team_timeline

            df = parse_nfl_ngs_trends_team_timeline(nfl_ngs_trends_team_timeline(team_id="0610", return_parsed=False))
            print(df.shape)
    """
    return table(_timeline(raw), TEAM_TIMELINE, return_as_pandas)


def parse_nfl_ngs_trends_coaches(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per head coach, coordinator or play caller.

    Args:
        raw: What ``nfl_ngs_trends_coaches()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_coaches
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_coaches

            df = parse_nfl_ngs_trends_coaches(nfl_ngs_trends_coaches(team_id="1400", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "coaches"), COACHES, return_as_pandas)


def parse_nfl_ngs_trends_insights(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per written insight: its player or teams, title and notes.

    Args:
        raw: What ``nfl_ngs_trends_insights()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ngs_trends_insights
            from sportsdataverse.nfl.nfl_ngs_trends_parsers import parse_nfl_ngs_trends_insights

            df = parse_nfl_ngs_trends_insights(nfl_ngs_trends_insights(season=2023, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "blurbs"), INSIGHTS, return_as_pandas)
