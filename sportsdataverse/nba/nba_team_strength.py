"""NBA / WNBA team strength (BB-D19): ``nba.team_strength``.

Adjusted offensive / defensive / net ratings from a possession ridge, strength of schedule and
strength of victory, with pace and the four factors for and against from BB-D3's
:func:`sportsdataverse.nba.nba_team_season_rates.nba_team_season_rates`. The definitions are in
:mod:`sportsdataverse._common.team_strength`. ``league_id="10"`` reads the WNBA releases;
:mod:`sportsdataverse.wnba.wnba_team_strength` binds it.

The ``nba_stats_possessions`` and ``nba_stats_schedules`` releases are read once: the same
possession rows feed the BB-D3 rates and the ridge, and the schedule's final scores give the
wins and the games behind SOS and SOV.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._common.rate_gates import NBA_LEVEL
from sportsdataverse._common.team_season_rates import team_season_rates
from sportsdataverse._common.team_strength import (
    GAMES_SCHEMA,
    RIDGE_LAMBDA,
    possession_ridge_ratings,
    team_strength,
)
from sportsdataverse.nba.nba_team_season_rates import (
    _LEAGUES,
    _check_args,
    _league_loaders,
    _played_games,
    nba_possession_rate_rows,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nba_team_strength", "nba_team_strength_from_frames"]


def _schedule_games(schedule: pl.DataFrame, season_type: str) -> pl.DataFrame:
    """Two rows per completed game of ``season_type``: each side, its opponent and the result."""
    done = _played_games(schedule, season_type)
    sides = [("home_team_id", "away_team_id", pl.col("home_pts") > pl.col("away_pts"))]
    sides.append(("away_team_id", "home_team_id", pl.col("away_pts") > pl.col("home_pts")))
    return pl.concat(
        [
            done.select(
                "season", "game_id", pl.col(team).alias("team_id"), pl.col(opp).alias("opp_team_id"), won.alias("won")
            )
            for team, opp, won in sides
        ]
    ).cast(GAMES_SCHEMA)


@overload
def nba_team_strength(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = "regular-season",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def nba_team_strength(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = "regular-season",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def nba_team_strength(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = "regular-season",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Team strength from possessions: adjusted ratings, SOS, SOV, pace and the four factors.

    One row per team and season. The adjusted ratings are a ridge regression of points per 100
    on each possession on offense, defense and home terms (penalty
    :data:`~sportsdataverse._common.team_strength.RIDGE_LAMBDA`, fit by season-disjoint CV):
    points scored / allowed per 100 against an average opponent on a neutral court. SOS is the
    mean opponent ``adj_net_rtg`` over the team's games, SOV the same over its wins.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
            The WNBA season is its calendar year.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        season_type: ``"regular-season"`` (default), ``"preseason"``, ``"playoffs"`` or
            ``"play-in"``, matched to the schedule's ``season_type``. The ridge, the rates and the
            games all use it.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id)``; ``team_id`` is the stats.nba.com team id (Int64).
        ``games``, ``poss`` / ``opp_poss``, ``pts`` / ``opp_pts`` are the season totals from the
        possessions; ``wins`` / ``losses`` come from the schedule's final scores (a game never played, scored
        0-0, counts for neither side). The rated
        metrics are ``adj_off_rtg``, ``adj_def_rtg``, ``adj_net_rtg``, ``sos``, ``sov`` and the
        BB-D3 rates (``off_rtg``, ``def_rtg``, ``net_rtg``, ``pace``, the four factors and the
        four against). Each has ``<m>_rank`` (1 = best; ``adj_def_rtg``, ``def_rtg``,
        ``tov_pct`` and the opponent shooting, rebounding and free-throw rates rank low first;
        ``sos`` ranks the hardest schedule first), ``<m>_pct`` (the Weibull percentile) and
        ``<m>_n`` (possessions for the ratings, completed games against a rated opponent for
        SOS, the clock in regulation games for pace, wins over a rated opponent for SOV). Ranks
        are within the season, among teams with at least half the most games, the BB-D3 rates'
        also behind their :data:`~sportsdataverse._common.rate_gates.TEAM_MIN_N` gate, and null
        under five teams. Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``, or ``season_type`` is not one
            of the four above (checked before any data is loaded).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_team_strength import nba_team_strength
            strength = nba_team_strength(2026)
            strength.sort("adj_net_rtg_rank").select("team_id", "adj_net_rtg", "sos", "sov").head()

        WNBA via ``league_id``::

            wnba = nba_team_strength(2025, league_id="10")
    """
    _check_args(league_id, season_type)
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    load_possessions, load_schedule, offset = _league_loaders(league_id)
    loader_seasons = [s - offset for s in seasons_list]
    schedule = load_schedule(loader_seasons)
    rows = nba_possession_rate_rows(
        load_possessions(loader_seasons), schedule, league_id=league_id, season_type=season_type
    )
    out = _strength(rows, schedule, league_id, season_type)  # no game of season_type: zero rows
    return out.to_pandas() if return_as_pandas else out


def _strength(rows: pl.DataFrame, schedule: pl.DataFrame, league_id: str, season_type: str) -> pl.DataFrame:
    """The team-strength table from possession rate rows and the schedule behind them."""
    return team_strength(
        team_season_rates(rows, minutes_per_game=_LEAGUES[league_id][1], level=NBA_LEVEL[league_id]),
        possession_ridge_ratings(rows, lam=RIDGE_LAMBDA[league_id]),
        _schedule_games(schedule, season_type) if schedule.height else pl.DataFrame(schema=GAMES_SCHEMA),
    )


def _check_game_ids(possessions: pl.DataFrame, schedule: pl.DataFrame, league_id: str) -> None:
    """Raise unless both frames carry ``league_id``'s 10-digit text ``game_id``s."""
    if possessions.schema["game_id"] != schedule.schema["game_id"]:
        raise TypeError(
            f"nba_team_strength_from_frames: game_id is {possessions.schema['game_id']} in possessions but "
            f"{schedule.schema['game_id']} in schedule"
        )
    if possessions.schema["game_id"] != pl.Utf8:
        raise TypeError(
            f"nba_team_strength_from_frames: game_id is {possessions.schema['game_id']} in both frames; it must be the "
            "zero-padded text id (0022400061)"
        )
    for name, frame in (("possessions", possessions), ("schedule", schedule)):
        well_formed = pl.col("game_id").str.contains(rf"^{league_id}\d{{8}}$").fill_null(False)
        bad = frame.filter(~well_formed).get_column("game_id")
        if bad.len():
            raise ValueError(
                f"nba_team_strength_from_frames: {name} has game_id values that are not 10 digits starting with {league_id!r}, "
                f"such as {bad[0]!r}; keep the leading zeros (0022400061) and pass the frames' own league_id"
            )


def _check_frames_agree(possessions: pl.DataFrame, schedule: pl.DataFrame, league_id: str, season_type: str) -> None:
    """Raise unless both frames carry ``league_id``'s 10-digit text ``game_id``s, no possession is repeated, every
    possession's game is in the schedule under the same season with a ``season_type`` (and, for the games being
    rated, a final score), and the shot counts add up to the points.

    The neutral-site list is keyed by the zero-padded id, so an id that lost its zeros would join and still drop
    the neutral-site flag. All 61 released NBA and WNBA seasons pass.

    ``points`` is a score delta and the rates are built from the made-shot counts. Over the 61 released NBA and
    WNBA seasons they differ in one game, by one point (0020900216). Possessions built before the 2026-11-08
    missed-free-throw fix (sportsdataverse-py #1123) count some misses as makes and run up to 9% over. The limit
    is 0.1% of a season's points and 1% of a team's, never under 5: a handful of games is not rejected over a point,
    and a team may drift a little between exports, but 1% is already about 1 point per 100 on its rating.
    """
    _check_game_ids(possessions, schedule, league_id)
    missing = set(possessions.get_column("season").unique().to_list()) - set(
        schedule.get_column("season").unique().to_list()
    )
    if missing:
        raise ValueError(
            f"nba_team_strength_from_frames: no schedule for possession season(s) {sorted(missing, key=str)}"
        )
    if possessions.select("game_id", "period", "possession_number").is_duplicated().any():
        raise ValueError("nba_team_strength_from_frames: possessions repeats a (game_id, period, possession_number)")
    key = ["game_id", pl.col("season").cast(pl.Int64)]
    usable = schedule.filter(pl.col("season_type").is_not_null()).select(key)
    orphans = possessions.select(key).unique().join(usable, on=["game_id", "season"], how="anti")
    if orphans.height:
        raise ValueError(
            f"nba_team_strength_from_frames: {orphans.height} game(s) in possessions are not in schedule under the "
            f"same season with a season_type, such as {orphans.get_column('game_id').min()}; their possessions or "
            "result would be dropped, so refresh the schedule"
        )
    final = (pl.col("home_pts") != pl.col("away_pts")).fill_null(False)
    unscored = schedule.filter((pl.col("season_type") == season_type) & ~final).join(
        possessions.select("game_id"), on="game_id", how="semi"
    )
    if unscored.height:
        raise ValueError(
            f"nba_team_strength_from_frames: {unscored.height} {season_type} game(s) with possessions have no final "
            f"score in schedule, such as {unscored.get_column('game_id').min()}; the record, SOS and SOV would miss "
            "them, so refresh the schedule"
        )
    made = (2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).sum()
    for key, share in ((["season"], 0.001), (["season", "offense_team_id"], 0.01)):
        off = possessions.group_by(key).agg(made.alias("made"), pl.col("points").sum())
        off = off.filter((pl.col("made") - pl.col("points")).abs() > pl.max_horizontal(share * pl.col("points"), 5))
        if off.height:
            raise ValueError(
                "nba_team_strength_from_frames: made shots do not add up to the points scored, such as "
                f"({', '.join(key)}, made, points) {off.sort(key).row(0)}; rebuild these possessions"
            )


def nba_team_strength_from_frames(
    possessions: pl.DataFrame,
    schedule: pl.DataFrame,
    *,
    league_id: str = "00",
    season_type: str = "regular-season",
) -> pl.DataFrame:
    """:func:`nba_team_strength` on frames the caller already holds, with no download.

    The release producers (hoopR-nba-stats-data, wehoop-wnba-stats-data) build the
    ``nba_team_strength`` / ``wnba_team_strength`` releases from their own
    possessions and schedules through this (anyone else should read the possessions release:
    the copies committed in those repos are older); :func:`nba_team_strength` loads the same two
    frames from the releases and runs the same math without these checks.

    Args:
        possessions: ``nba_stats_possessions`` / ``wnba_stats_possessions`` rows for the seasons
            (the release schema; a producer's committed ``{nba,wnba}_possessions_{season}.parquet``).
        schedule: ``nba_stats_schedules`` / ``wnba_stats_schedules`` rows covering every season in
            ``possessions`` (a producer's ``{nba,wnba}_schedule_{season}.parquet``).
        league_id: ``"00"`` NBA or ``"10"`` WNBA. It picks the ridge penalty and the quarter length, and the
            frames' ``game_id``s must start with it.
        season_type: ``"regular-season"`` (default), ``"preseason"``, ``"playoffs"`` or
            ``"play-in"``.

    Returns:
        The :func:`nba_team_strength` frame: one row per ``(season, team_id)``; zero rows for empty
        input. ``wins``, ``losses``, ``sos`` and ``sov`` (and their ``_n``) come from every completed game
        in the schedule; ``games``, the ratings and the rates come from the possessions. A completed
        game missing from the possessions is not an error (the released WNBA 1998 and 2006 seasons
        each have one), so for a table as of a date cut **both** frames to the games before it: with
        only the possessions cut, the record, SOS and SOV count the later games.

    Raises:
        ValueError: If ``league_id`` or ``season_type`` is unknown, a season or a game in
            ``possessions`` is not in ``schedule`` (the same season, any ``season_type`` but null), a game being
            rated has possessions but no final score, a possession is repeated, a ``game_id`` is not 10 digits
            starting with ``league_id``, a season's made shots and points disagree by more than 0.1%
            (1% for one team, at least 5 points), or
            non-empty possessions match no schedule game.
        TypeError: If the two frames' ``game_id`` dtypes differ or are not text (an integer id loses its
            leading zeros, and with them the neutral-site flag).

    Example:
        Quick start::

            from sportsdataverse.nba import load_nba_stats_possessions, load_nba_stats_schedules
            from sportsdataverse.nba.nba_team_strength import nba_team_strength_from_frames

            # the release loaders take the START year (2025 = 2025-26); the table's season is 2026
            strength = nba_team_strength_from_frames(load_nba_stats_possessions(2025), load_nba_stats_schedules(2025))
    """
    _check_args(league_id, season_type)
    if possessions.height and schedule.height:
        _check_frames_agree(possessions, schedule, league_id, season_type)
    rows = nba_possession_rate_rows(possessions, schedule, league_id=league_id, season_type=season_type)
    if possessions.height and not rows.height:
        raise ValueError(
            f"nba_team_strength_from_frames: no possession matched a {season_type} schedule game "
            "(check the season type and that both frames come from the same league)"
        )
    return _strength(rows, schedule, league_id, season_type)
