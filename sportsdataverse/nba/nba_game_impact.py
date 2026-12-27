"""NBA / WNBA game impact box (BB-D6): ``nba.game_player_impact`` and ``nba.game_lineups_used``.

Builds the :mod:`sportsdataverse._common.game_impact` tables from four stats.nba.com releases:

* ``nba_stats_pbp`` -- each action's period clock (``seconds_remaining``), what it scored
  (``event_type``, ``shot_value``, ``team_id`` and whether a free throw carries a score) and
  free-throw / foul flags;
* ``nba_stats_game_lineups`` -- the ten players on the floor at each action, keyed on
  ``(game_id, action_number)``;
* ``nba_stats_possessions`` -- the possessions and their lineups (every row counts, as in
  :mod:`sportsdataverse.nba.nba_team_season_rates`);
* ``nba_stats_schedules`` -- the home and away team of each game, and its final score.

``league_id="10"`` reads the WNBA twins; :mod:`sportsdataverse.wnba.wnba_game_impact` binds it.

Points come from the action that scored them (a made field goal its shot value, a made free
throw 1), so a team's points over a game are its box-score total; the running score is not read,
since the feed carries wrong scores on single rows. An action's clock is the time since the
previous action in the period (the period length before the first), and the period's last action
also holds the rest of the clock to 0:00, which tiles each period exactly (given a clock on
every action), so a team's ``seconds`` over a game are the game's length (regulation plus each
overtime played).
:func:`nba_lineup_totals_check` holds the five-man units to both, and :func:`nba_impact_rows`
warns :class:`~sportsdataverse.errors.LineupTotalsWarning` naming any game that misses.
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._common.game_impact import (
    credit_free_throws_to_foul_lineup,
    game_lineups_used,
    game_player_impact,
    impact_row_schema,
    lineup_totals_check,
)
from sportsdataverse.errors import LineupTotalsWarning
from sportsdataverse.nba.nba_lineups import lineup_join_keys
from sportsdataverse.nba.nba_possession_flags import _HALF_GAME_FIRST_PERIOD_SECONDS, _played_periods

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nba_game_lineups_used", "nba_game_player_impact", "nba_impact_rows", "nba_lineup_totals_check"]

#: league_id -> quarter seconds.
_QUARTER = {"00": 720.0, "10": 600.0}
#: Half seconds: the WNBA through 2005, and the NBA's Rising Stars exhibition (never two 12-minute quarters).
_HALF_SECONDS = 1200.0
_OT_SECONDS = 300.0
_PLAYER = pl.Int64()
_ROWS = impact_row_schema(_PLAYER)
#: The pbp columns the builder reads (the release carries 49).
_PBP_COLUMNS = (
    "season", "game_id", "order_index", "action_number", "period", "seconds_remaining",
    "event_type", "team_id", "shot_value", "score_home", "score_away", "is_free_throw", "is_foul",
)  # fmt: skip


def _event_points(side: str) -> pl.Expr:
    """The points ``side`` scored on each action, read from the action itself.

    A made field goal (``event_type`` ``made_shot``) scores its ``shot_value``; a made free throw
    scores 1, a free throw being made when it carries a score string other than the legacy
    ``"0"`` (:func:`sportsdataverse.nba.nba_possession_rules.is_made_ft_row`'s rule, which reads
    whether the row has a score, never its value). The points go to the action's ``team_id``.

    The running score is not read: stats.nba.com files wrong scores on single rows (the ends
    of the 3rd and 4th quarters of 0022500232 carry the halftime 60-55; a made layup of
    0022600101 sits at the end of the 1st quarter with the final 108-111), and a score delta
    turned those into tens of points for one lineup and minus as many for the next. Event
    points give the box score in those games and in every committed fixture game.

    Args:
        side: ``"home"`` or ``"away"``; the frame carries ``home_team_id`` / ``away_team_id``.

    Returns:
        An Int64 expression, 0 on an action that scored nothing for ``side``.
    """
    made_ft = pl.any_horizontal(
        (pl.col(c).cast(pl.Utf8).fill_null("").str.strip_chars().is_in(["", "0"]) == False)
        for c in ("score_home", "score_away")
    )
    points = (
        pl.when(pl.col("event_type") == "made_shot")
        .then(pl.col("shot_value").cast(pl.Int64).fill_null(0))
        .when((pl.col("event_type") == "free_throw") & made_ft)
        .then(pl.lit(1, pl.Int64))
        .otherwise(pl.lit(0, pl.Int64))
    )
    scorer = pl.col("team_id").cast(pl.Int64, strict=False)
    return pl.when(scorer == pl.col(f"{side}_team_id")).then(points).otherwise(pl.lit(0, pl.Int64))


def _check_league(league_id: str) -> None:
    if league_id not in _QUARTER:
        raise ValueError(f"league_id must be one of {sorted(_QUARTER)}, got {league_id!r}")


def _actions(pbp: pl.DataFrame, lineups: pl.DataFrame, games: pl.DataFrame, quarter: float) -> pl.DataFrame:
    """One row per play-by-play action in game order: its clock, points and the lineup at the action."""
    # the integer keys are cast on both sides; game_id only on the release, so a pbp whose game_id is not
    # text still fails the join loudly instead of casting an int-origin id that misses its leading zeros
    nums = [
        pl.col(c).cast(pl.Int64) for c in ("action_number", "order_index") if c in lineups.columns and c in pbp.columns
    ]
    lineups = lineups.with_columns(pl.col("game_id").cast(pl.Utf8), *nums)
    pbp = pbp.with_columns(nums)
    keys = lineup_join_keys(pbp, lineups)
    on_floor = lineups.select(
        *keys,
        *[pl.col(f"home_player_{i}").cast(_PLAYER).alias(f"home_{i}") for i in range(1, 6)],
        *[pl.col(f"away_player_{i}").cast(_PLAYER).alias(f"away_{i}") for i in range(1, 6)],
    ).unique(keys, keep="first")
    # The WNBA played two 20-minute halves through 2005, and so did the NBA's Rising Stars games: a
    # first period longer than any quarter makes the game a two-half one (the rule add_possession_flags
    # uses), its periods 3+ overtimes.
    clock = pl.col("seconds_remaining")
    pbp = _played_periods(pbp)
    halves = clock.filter(pl.col("period") == 1).max().over("game_id") > _HALF_GAME_FIRST_PERIOD_SECONDS
    regulation = pl.col("period") <= pl.when(halves).then(2).otherwise(4)
    # An exhibition can have shorter quarters (eight or ten minutes on All-Star weekend, eleven in
    # 0011400080): the game's highest clock reading, to the minute above, is their length. A clock that
    # never passes an overtime's is no clock (first-to-a-score games), so those keep the full length.
    full = pl.when(halves).then(pl.lit(_HALF_SECONDS)).otherwise(pl.lit(quarter))
    top = (clock.max().over("game_id") / 60).ceil() * 60
    reg_len = pl.when(top.is_between(_OT_SECONDS, full, closed="none")).then(top).otherwise(full)
    period_len = pl.when(regulation).then(reg_len).otherwise(pl.lit(_OT_SECONDS))
    return (
        pbp.select(_PBP_COLUMNS)
        .with_columns(pl.col("game_id").cast(pl.Utf8), pl.col("action_number").cast(pl.Int64))
        # Five WNBA games (1021400041) start their quarters at 12:00 and play on from 10:00.
        .with_columns(
            pl.when(clock > period_len).then(period_len).otherwise(clock).alias("seconds_remaining"),
            period_len.alias("_period_len"),
        )
        .join(games, on="game_id", how="inner", validate="m:1")
        .sort(["game_id", "order_index"])
        .with_columns(
            *[_event_points(s).alias(f"{s}_pts") for s in ("home", "away")],
            (
                pl.col("seconds_remaining").shift(1).over(["game_id", "period"]).fill_null(pl.col("_period_len"))
                - pl.col("seconds_remaining")
            ).alias("seconds"),
        )
        .with_columns(
            # The period's last action (by position: rows are in order) holds the floor to 0:00,
            # so a period with no 0:00 row (a feed cut short) still sums to its length.
            pl.when(pl.int_range(pl.len()).over(["game_id", "period"]) == pl.len().over(["game_id", "period"]) - 1)
            .then(pl.col("seconds") + pl.col("seconds_remaining"))
            .otherwise(pl.col("seconds"))
            .alias("seconds")
        )
        .join(on_floor, on=keys, how="left")
        .sort(["game_id", "order_index"])  # a join need not keep order; the foul fill reads it
    )


def _action_rows(pbp: pl.DataFrame, lineups: pl.DataFrame, games: pl.DataFrame, quarter: float) -> pl.DataFrame:
    """One impact row per play-by-play action, free throws on the lineup of their foul."""
    actions = credit_free_throws_to_foul_lineup(
        _actions(pbp, lineups, games, quarter),
        is_free_throw=pl.col("is_free_throw").eq(True),
        is_foul=pl.col("is_foul").eq(True),
        period="period",
        clock="seconds_remaining",
    )
    return actions.with_columns(pl.lit(0).alias("home_poss"), pl.lit(0).alias("away_poss"))


def _possession_rows(possessions: pl.DataFrame, games: pl.DataFrame, keep: tuple[str, ...] = ()) -> pl.DataFrame:
    """One impact row per possession, its offense and defense mapped to home and away; ``keep`` rides along."""
    slots = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]
    poss = possessions.select("season", "game_id", "offense_team_id", *slots, *keep)
    poss = poss.with_columns(pl.col("game_id").cast(pl.Utf8)).join(games, on="game_id", how="inner", validate="m:1")
    offense = pl.col("offense_team_id").cast(pl.Int64)
    home_off = offense == pl.col("home_team_id")
    # An offense that is neither side has no home/away to credit.
    poss = poss.filter(home_off | (offense == pl.col("away_team_id")))
    return poss.with_columns(
        *[
            pl.when(home_off).then(pl.col(f"off_player_{i}")).otherwise(pl.col(f"def_player_{i}")).alias(f"home_{i}")
            for i in range(1, 6)
        ],
        *[
            pl.when(home_off).then(pl.col(f"def_player_{i}")).otherwise(pl.col(f"off_player_{i}")).alias(f"away_{i}")
            for i in range(1, 6)
        ],
        pl.lit(0.0).alias("seconds"),
        pl.lit(0).alias("home_pts"),
        pl.lit(0).alias("away_pts"),
        home_off.cast(pl.Int64).alias("home_poss"),
        (~home_off).cast(pl.Int64).alias("away_poss"),
    )


def nba_impact_rows(
    pbp: pl.DataFrame,
    game_lineups: pl.DataFrame,
    possessions: pl.DataFrame,
    schedule: pl.DataFrame,
    *,
    league_id: str = "00",
) -> pl.DataFrame:
    """Map the stats.nba.com releases onto the game-impact row frame.

    One row per play-by-play action (its clock and points, on the lineup at that action; a free
    throw on the lineup at its own foul (the latest, or the one logged after it at the same clock reading; not an earlier period's once clock has run)) and one per possession (its lineup and which side had
    the ball). Games not in ``schedule`` are dropped, and so are the possessions of a game with
    no play-by-play actions and those whose offense is neither team. A period the feed only starts or
    ends, and a row filed under period 0, is left out: nobody played it.

    The rows are checked with :func:`nba_lineup_totals_check`; a team-game whose five-man units
    do not add up to its final score, possessions and game length is named in a
    :class:`~sportsdataverse.errors.LineupTotalsWarning` (a warning, not an error, so that one
    bad game does not stop a season build).

    Args:
        pbp: ``load_nba_stats_pbp`` / ``load_wnba_stats_pbp`` rows (``game_id``, ``order_index``,
            ``action_number``, ``period``, ``seconds_remaining``, ``event_type``, ``team_id``,
            ``shot_value``, ``score_home``, ``score_away``, ``is_free_throw``, ``is_foul``,
            ``season``).
        game_lineups: ``load_nba_stats_game_lineups`` / ``load_wnba_stats_game_lineups`` rows.
        possessions: ``load_nba_stats_possessions`` / ``load_wnba_stats_possessions`` rows.
        schedule: ``load_nba_stats_schedules`` / ``load_wnba_stats_schedules`` rows
            (``game_id``, ``home_team_id``, ``away_team_id``, and ``home_pts`` / ``away_pts``
            when present, for the check), every season type.
        league_id: ``"00"`` NBA (12-minute quarters) or ``"10"`` WNBA (10-minute quarters).

    Returns:
        Rows in :func:`sportsdataverse._common.game_impact.impact_row_schema` with Int64 player ids.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``.

    Warns:
        LineupTotalsWarning: Naming the games whose five-man units do not add up.

    Example:
        Quick start::

            from sportsdataverse.nba import nba_loaders as L
            from sportsdataverse.nba.nba_game_impact import nba_impact_rows
            rows = nba_impact_rows(L.load_nba_stats_pbp(2025), L.load_nba_stats_game_lineups(2025),
                                   L.load_nba_stats_possessions(2025), L.load_nba_stats_schedules(2025))
    """
    _check_league(league_id)
    if pbp.height == 0 or schedule.height == 0:
        return pl.DataFrame(schema=_ROWS)
    games = schedule.select(
        pl.col("game_id").cast(pl.Utf8), pl.col("home_team_id").cast(pl.Int64), pl.col("away_team_id").cast(pl.Int64)
    ).unique("game_id")
    cols = list(_ROWS)
    parts = [_action_rows(pbp, game_lineups, games, _QUARTER[league_id]).select(cols)]
    if possessions.height:
        # Possessions only for games with actions: alone they would publish poss with no points.
        played = games.join(parts[0].select("game_id").unique(), on="game_id", how="semi")
        parts.append(_possession_rows(possessions, played).select(cols))
    rows = pl.concat([p.cast(_ROWS) for p in parts])
    off = nba_lineup_totals_check(rows, schedule)
    if off.height:
        ids = off["game_id"].unique().sort().to_list()
        shown = ", ".join(ids[:20]) + (f" and {len(ids) - 20} more" if len(ids) > 20 else "")
        warnings.warn(
            f"{off.height} team-game(s) in {len(ids)} game(s) whose five-man lineups do not add up to the team's "
            f"points, possessions or minutes (see nba_lineup_totals_check): {shown}",
            LineupTotalsWarning,
            stacklevel=2,
        )
    return rows


def _finals(schedule: pl.DataFrame) -> pl.DataFrame | None:
    """Each team's final score from the schedule (``home_pts`` / ``away_pts``), or ``None`` without them."""
    if not {"home_pts", "away_pts"} <= set(schedule.columns):
        return None
    return pl.concat(
        schedule.select(
            pl.col("game_id").cast(pl.Utf8),
            pl.col(f"{side}_team_id").cast(pl.Int64).alias("team_id"),
            pl.col(f"{side}_pts").cast(pl.Int64, strict=False).alias("pts"),
        )
        for side in ("home", "away")
    )


def nba_lineup_totals_check(rows: pl.DataFrame, schedule: pl.DataFrame | None = None) -> pl.DataFrame:
    """The team-games whose five-man lineups do not add up to the team's game.

    The five-man units (:func:`nba_game_lineups_used`) keep the stretches with five distinct
    known players on a side; their points, possessions and seconds must sum to the team's final
    score, possessions and game length. A source lineup that lists one player twice drops its
    stretch from the units (0022500595, 0022500314 and 0022600138 as published), and points
    read from a wrong running score put the units off the box score (0022500232, 0022600101).

    Args:
        rows: :func:`nba_impact_rows` output.
        schedule: Optional ``load_nba_stats_schedules`` / ``load_wnba_stats_schedules`` rows; their
            ``home_pts`` / ``away_pts`` are the box-score reference for the points. Without them
            (or for a game with no score yet) the points are checked against the rows' own
            action points.

    Returns:
        One row per ``(season, game_id, team_id)`` that disagrees: ``opp_team_id``, then
        ``unit_<total>`` beside ``team_<total>`` for ``seconds``, ``poss``, ``opp_poss``, ``pts``
        and ``opp_pts`` (:func:`sportsdataverse._common.game_impact.lineup_totals_schema`). Zero
        rows when every team-game adds up.

    Raises:
        polars.exceptions.ColumnNotFoundError: ``schedule`` has ``home_pts`` / ``away_pts`` but
            not ``home_team_id`` / ``away_team_id``.

    Example:
        Quick start::

            from sportsdataverse.nba import nba_loaders as L
            from sportsdataverse.nba.nba_game_impact import nba_impact_rows, nba_lineup_totals_check
            schedule = L.load_nba_stats_schedules(2025)
            rows = nba_impact_rows(L.load_nba_stats_pbp(2025), L.load_nba_stats_game_lineups(2025),
                                   L.load_nba_stats_possessions(2025), schedule)
            nba_lineup_totals_check(rows, schedule)

    See Also:
        :class:`sportsdataverse.errors.LineupTotalsWarning`, which :func:`nba_impact_rows` warns
        with these games; hoopR's ``nba_*`` loaders (https://hoopR.sportsdataverse.org) for the R
        side of the releases.
    """
    return lineup_totals_check(rows, None if schedule is None else _finals(schedule))


def _load_releases(seasons: int | list[int], league_id: str) -> tuple[pl.DataFrame, ...]:
    """The (pbp, game lineups, possessions, schedule) releases for ``seasons`` (named by the year they end)."""
    _check_league(league_id)
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    if league_id == "10":
        from sportsdataverse.wnba import wnba_loaders as L

        args = seasons_list
        return (
            L.load_wnba_stats_pbp(args),
            L.load_wnba_stats_game_lineups(args),
            L.load_wnba_stats_possessions(args),
            L.load_wnba_stats_schedules(args),
        )
    from sportsdataverse.nba import nba_loaders as N

    args = [s - 1 for s in seasons_list]  # the NBA loaders take the start year
    return (
        N.load_nba_stats_pbp(args),
        N.load_nba_stats_game_lineups(args),
        N.load_nba_stats_possessions(args),
        N.load_nba_stats_schedules(args),
    )


def _load_rows(seasons: int | list[int], league_id: str) -> pl.DataFrame:
    """Load the four releases for ``seasons`` and build the rows."""
    return nba_impact_rows(*_load_releases(seasons, league_id), league_id=league_id)


def nba_game_player_impact(
    seasons: int | list[int], *, league_id: str = "00", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """The game impact box: per player and game, minutes, on-court possessions, +/- and ratings.

    The on-court +/- is the official box score's: on the 2025-26 NBA season it equals
    stats.nba.com's ``plus_minus_points`` on 91% of player-games, the rest being on-court lineup
    errors in the source. The definitions are in :mod:`sportsdataverse._common.game_impact`.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
            The WNBA season is its calendar year.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, game_id, team_id, player_id)``: ``opp_team_id``, ``minutes`` and
        ``seconds`` on the floor, ``poss`` / ``opp_poss`` (offensive / defensive possessions on the
        floor), ``pts`` / ``opp_pts`` (points scored / allowed while on), ``plus_minus``,
        ``off_rtg`` / ``def_rtg`` / ``net_rtg`` (per 100 possessions) and their ``_n`` sample sizes.
        Ids are the stats.nba.com ids (Int64; ``game_id`` a String). Every game of every season
        type is included. Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_impact import nba_game_player_impact
            box = nba_game_player_impact(2026)
            box.filter(game_id="0022500101")
    """
    out = game_player_impact(_load_rows(seasons, league_id), player_dtype=_PLAYER)
    return out.to_pandas() if return_as_pandas else out


def nba_game_lineups_used(
    seasons: int | list[int], *, league_id: str = "00", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """The lineups used: per five-man unit and game, minutes, possessions, +/- and ratings.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
            The WNBA season is its calendar year.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, game_id, team_id, lineup_id)``: ``lineup_id`` (the five player ids
        sorted and joined with ``-``), ``player_1..5``, and the same totals and ratings as
        :func:`nba_game_player_impact`, sorted by minutes within each team and game. Empty input
        returns that schema with zero rows.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_impact import nba_game_lineups_used
            units = nba_game_lineups_used(2026)
            units.filter(game_id="0022500101").group_by("team_id").head(5)
    """
    out = game_lineups_used(_load_rows(seasons, league_id), player_dtype=_PLAYER)
    return out.to_pandas() if return_as_pandas else out
