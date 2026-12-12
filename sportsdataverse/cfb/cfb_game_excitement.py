"""Football game excitement: Game on Paper's GEI, lead changes and the biggest swing, ranked within the season.

The football side of :mod:`sportsdataverse._common.game_excitement`, the method and columns of the
basketball :func:`~sportsdataverse.nba.nba_game_page.season_game_excitement`. It reads the
ESPN-processed play frame (:class:`~sportsdataverse.cfb.cfb_pbp.CFBPlayProcess` / ``NFLPlayProcess``
output, the ``espn_cfb_pbp`` / ``espn_nfl_pbp`` releases); :mod:`sportsdataverse.nfl.nfl_game_excitement`
binds the NFL.

The index is Game on Paper's ``calculateGEI`` (``astro/src/resources/python.ts``):
``GEI_SCALE / n * sum(|home WP change|)`` over the game's ``n`` rows in play order. Each row's home WP
is ``home_wp_before`` (the offense's ``wp_before`` turned to the home side), its change runs to the next
row's, and the last row of a completed game goes to the result (1 if home won, 0 if it lost, 0.5 for a
tie, whoever had the ball); a live game's last row goes to its ``home_wp_after``. The scale is Game on
Paper's 179.01777401608126 for both leagues, so a board and a game page print the same number; the
2025 releases average 174 rows a game in college and 177 in the NFL, so like basketball's per-league
scale it reads as the WP movement of a game of average length.

On every completed 2025 game (955 of 956 college, all 285 NFL) it equals ``calculateGEI`` computed from
``wp_before`` and ``pos_team`` to within 1e-6: ``home_wp_before`` is that value carried through float32.

A game is completed when ``status_type_completed`` says so and its plays reach the end: the fourth
quarter, or the release's ``homeFinalScore`` / ``awayFinalScore`` (a game called early). Where the frame
has that final, the last running score must name the same winner: 11 of 2025's college games end off their
final, and one of them (401762508, plays end 10-17, final 31-27) stops short of it. A game whose plays stop
short (that one, the old feed's stub games) keeps its GEI so far but is not ranked, as in basketball. ``lead_changes`` counts over ``scoringPlay`` rows only, Game on Paper's
football rule, so a non-scoring row carrying a stale score never counts.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._common.game_excitement import gei_steps, rank_excitement, winner_low
from sportsdataverse._common.game_story import drop_rows_without_game_id
from sportsdataverse._codegen_runtime import _pandas_ids

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["cfb_game_excitement"]

#: Game on Paper's football GEI scale (``calculateGEI``), used for college and the NFL alike.
GEI_SCALE = 179.01777401608126
_REGULATION = 4
_REQUIRED = (
    "game_id",
    "season",
    "game_play_number",
    "period.number",
    "homeTeamId",
    "awayTeamId",
    "homeScore",
    "awayScore",
    "home_wp_before",
    "home_wp_after",
    "status_type_completed",
    "scoringPlay",
)


def _lead(score: tuple[int, int]) -> int:
    """1 when home leads ``(home, away)``, -1 when away does, 0 on a tie."""
    return (score[0] > score[1]) - (score[0] < score[1])


def _one_game(game: pl.DataFrame) -> dict[str, Any]:
    """The :data:`~sportsdataverse._common.game_excitement.EXCITEMENT_SCHEMA` row of one game, in play order."""
    scores = game.select(pl.col("homeScore", "awayScore").cast(pl.Int64).forward_fill().fill_null(0))
    margin = (scores["homeScore"] - scores["awayScore"]).sign()
    reach = game["period.number"].cast(pl.Int64, strict=False).max()
    running = scores.row(-1)
    result = None  # the release's final, when the frame has one
    if {"homeFinalScore", "awayFinalScore"} <= set(game.columns):
        finals = game.select(pl.col("homeFinalScore", "awayFinalScore").cast(pl.Int64).drop_nulls().first())
        result = None if None in finals.row(0) else finals.row(0)
    # the plays end the game when they reach its final (a game called early), or the fourth quarter. There, plays
    # that end off the final still score the game when they name its winner (the final swing is the same); plays
    # that name another winner stop short of the result, so the game stays open
    fourth = reach is not None and reach >= _REGULATION
    ends = result == running or (fourth and (result is None or _lead(result) == _lead(running)))
    completed = bool((game["status_type_completed"] == True).any()) and ends
    final = None
    if completed:
        m = _lead(running)
        final = 1.0 if m > 0 else 0.0 if m < 0 else 0.5
    before = game["home_wp_before"].cast(pl.Float64).fill_nan(None)
    # the home WP after each row is the next row's before; the last row's is the result in a completed game (as
    # gei_steps takes it), else its own after
    last = final if final is not None else game["home_wp_after"].cast(pl.Float64).fill_nan(None)[-1]
    wp = before.shift(-1).scatter(game.height - 1, last)
    steps = gei_steps(wp, before[0], final)
    # a game with no WP at all has no GEI (sum() of an all-null series is 0, which would rank it)
    total, biggest = (steps.sum() if steps.count() else None), steps.max()
    leads = margin.filter((game["scoringPlay"] == True).fill_null(False) & (margin != 0))
    labels = game.select(
        pl.col("homeTeamId").cast(pl.Int64).alias("home_team_id"),
        pl.col("awayTeamId").cast(pl.Int64).alias("away_team_id"),
        pl.col("period.number").cast(pl.Int64, strict=False).alias("period_number"),
        *(
            [pl.col("clock.displayValue").cast(pl.String).alias("clock_display_value")]
            if "clock.displayValue" in game.columns
            else []
        ),
    )
    return {
        "game_id": int(game["game_id"][0]),
        "season": int(game["season"][0]),
        "gei": None if total is None else GEI_SCALE / game.height * float(total),
        "lead_changes": int((leads != leads.shift(1)).sum()),
        "max_swing_pts": None if biggest is None else 100.0 * float(biggest),
        "completed": completed,
        **winner_low(labels, wp, final),
    }


def _football_game_excitement(pbp: pl.DataFrame) -> pl.DataFrame:
    """:func:`cfb_game_excitement` without the pandas option."""
    for c in _REQUIRED:
        if c not in pbp.columns:
            raise pl.exceptions.ColumnNotFoundError(f"game_excitement needs column {c!r}")
    (pbp,) = drop_rows_without_game_id("game_excitement", pbp=pbp)
    pbp = pbp.sort("game_id", pl.col("game_play_number").cast(pl.Int64), nulls_last=True, maintain_order=True)
    rows = [_one_game(game) for _, game in pbp.group_by("game_id", maintain_order=True)]
    return rank_excitement(rows)


def cfb_game_excitement(pbp: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Every college football game's excitement index, lead changes and biggest swing, ranked within its season.

    Game on Paper's GEI on the ESPN-processed play frame, with the columns and ranks of the basketball
    :func:`~sportsdataverse.nba.nba_game_page.season_game_excitement` (the method is in the module
    docstring).

    Args:
        pbp: The ESPN-processed plays of one or many games: ``load_cfb_pbp`` (the ``espn_cfb_pbp``
            release) or a live game's ``CFBPlayProcess.plays_frame`` (set by ``run_processing_pipeline()``).
            Needs ``game_id``, ``season``, ``game_play_number``, ``period.number``, ``homeTeamId``,
            ``awayTeamId``, ``homeScore``, ``awayScore``, ``home_wp_before``, ``home_wp_after``,
            ``status_type_completed`` and ``scoringPlay``; ``clock.displayValue`` and
            ``homeFinalScore`` / ``awayFinalScore`` are read when present. One row per play: a duplicated
            row adds a zero swing but counts toward the game's rows, lowering its GEI.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per game, sorted by ``season`` then ``game_id``: ``game_id``, ``season``, ``gei``,
        ``lead_changes``, ``max_swing_pts`` (the largest of the changes the index sums, in percentage
        points), ``completed``, ``gei_rank`` (1 = the season's most exciting completed game, ties share
        the best rank), ``gei_pct`` (the share of the season's completed games with a GEI at or below
        this one), ``gei_n`` (the season's completed games), then the comeback low: ``winner_team_id``,
        ``winner_low_wp`` (0-1, the winner's lowest WP after any play), ``winner_low_period`` and
        ``winner_low_clock``. The rank columns are null for a game that is not completed, the winner
        columns for one that is not completed or ends tied. Rows without a ``game_id`` are dropped with a
        :class:`UserWarning`; an empty input returns an empty frame with these columns.

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``pbp`` lacks a required column.

    Example:
        Quick start::

            from sportsdataverse.cfb import load_cfb_pbp
            from sportsdataverse.cfb.cfb_game_excitement import cfb_game_excitement
            gei = cfb_game_excitement(load_cfb_pbp([2025]))

        The season's best games::

            gei.sort("gei_rank", nulls_last=True).head(10)

        A live game::

            from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
            proc = CFBPlayProcess(gameId=401752873)
            proc.espn_cfb_pbp()
            proc.run_processing_pipeline()
            cfb_game_excitement(proc.plays_frame)

        See Also:
            * `cfbfastR`_ -- the R companion for college football play-by-play

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    out = _football_game_excitement(pbp)
    return _pandas_ids(out) if return_as_pandas else out
