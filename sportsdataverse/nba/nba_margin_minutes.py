"""Score margin by game and minute: the builder behind a season "wall" of a team's or a league's games.

One row per game with the home side's margin at the end of every minute played, overtimes included, from the
ESPN play-by-play (``load_{nba,wnba,mbb,wbb}_pbp``). The away side's margins are the same numbers negated, so a
game is stored once.

* **The margin at minute m** is the running score after the last score made with ``m`` minutes or less gone. A
  play whose clock reads later than a play that follows it (a feed glitch) takes the later play's clock, never an
  earlier one, as in :mod:`sportsdataverse._common.game_flow`.
* **The running score** is the play-by-play's own. A correction (a basket taken off the board) therefore lowers
  it from the play that carries the correction on.
* ``home_lead_seconds`` / ``away_lead_seconds`` -- game clock each side spent ahead, by the same rule as
  ``game_flow``'s ``lead_sec``.
* ESPN's play-by-play of some games, most of them before 2005, misses baskets, so its last score is not the
  final. ``home_score`` / ``away_score`` are the play-by-play's own, for the reader to compare with the schedule.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package. sdv-db builds
``<league>.game_margins`` from it and Game on Paper's season wall reads that table.
"""

from __future__ import annotations

from typing import Final

import polars as pl

from sportsdataverse.basketball.espn_order_repairs import _sort_in_play_order
from sportsdataverse.nba.nba_game_page import GAME_PAGE_LEAGUES, game_regulation_periods

__all__ = ["MARGIN_MINUTES_SCHEMA", "margin_minutes"]

MARGIN_MINUTES_SCHEMA: Final[dict[str, pl.DataType]] = {
    "season": pl.Int64(),
    "game_id": pl.Int64(),
    "home_team_id": pl.Int64(),
    "away_team_id": pl.Int64(),
    "home_score": pl.Int64(),
    "away_score": pl.Int64(),
    "regulation_minutes": pl.Int64(),
    "minutes": pl.Int64(),
    "home_lead_seconds": pl.Float64(),
    "away_lead_seconds": pl.Float64(),
    "margins": pl.Utf8(),
}

_G: Final = "game_id"
_REGULATION_MINUTES: Final[dict[str, int]] = {"nba": 48, "wnba": 40, "mbb": 40, "wbb": 40}
_OVERTIME_SECONDS: Final = 300
_PLAY_COLUMNS: Final = (
    "season",
    _G,
    "home_team_id",
    "away_team_id",
    "period_number",
    "clock_display_value",
    "home_score",
    "away_score",
)


def _clock_seconds(clock: str = "clock_display_value") -> pl.Expr:
    """Seconds left in the period from ESPN's clock text: ``"11:42"``, or ``"42.3"`` in a period's last minute."""
    parts = pl.col(clock).str.strip_chars().str.split(":")
    minutes = pl.when(parts.list.len() == 2).then(parts.list.first()).otherwise(pl.lit("0"))
    return minutes.cast(pl.Float64, strict=False) * 60 + parts.list.last().cast(pl.Float64, strict=False)


def _with_periods(plays: pl.DataFrame, league: str, schedule: pl.DataFrame | None) -> pl.DataFrame:
    """One row per game with ``_periods``, the regulation periods it was played in."""
    games = plays.select(_G, "season").unique(_G, keep="first", maintain_order=True)
    own = pl.lit(None, dtype=pl.Float64).alias("_format")
    if schedule is not None and "format_regulation_periods" in schedule.columns:
        formats = schedule.select(
            pl.col(_G).cast(pl.Int64), pl.col("format_regulation_periods").cast(pl.Float64).alias("_format")
        ).unique(_G, keep="first")
        games = games.join(formats, on=_G, how="left")
    else:
        games = games.with_columns(own)
    return games.with_columns(
        pl.Series(
            "_periods",
            [
                game_regulation_periods(league, season=season, format_regulation_periods=fmt)
                for season, fmt in games.select("season", "_format").iter_rows()
            ],
            dtype=pl.Int64,
        )
    ).drop("season", "_format")


def _timed_scores(plays: pl.DataFrame, games: pl.DataFrame, regulation: int) -> pl.DataFrame:
    """Every play with a score: seconds since the tip (``_t``), home margin (``_m``) and the game's ``minutes``."""
    period, periods = pl.col("period_number").cast(pl.Int64), pl.col("_periods")
    length = pl.lit(regulation * 60) / periods
    left = _clock_seconds()
    points = pl.col("home_score") + pl.col("away_score")
    return (
        plays.join(games, on=_G, how="left")
        .with_columns(pl.col("home_score", "away_score").cast(pl.Int64))
        # a 0-0 after points were scored is a row without a score, not a score
        .with_columns(
            pl.when((pl.col("home_score") + pl.col("away_score") == 0) & (points.cum_max().over(_G) > 0))
            .then(None)
            .otherwise(pl.col("home_score", "away_score"))
            .name.keep()
        )
        .with_columns(pl.col("home_score", "away_score").forward_fill().over(_G))
        .with_columns(
            pl.when(period <= periods)
            .then(period * length - left)
            .otherwise(regulation * 60 + (period - periods) * _OVERTIME_SECONDS - left)
            .clip(lower_bound=0)
            .alias("_t"),
        )
        .drop_nulls(["_t", "home_score", "away_score"])
        # a clock that runs back must not put a later score before an earlier one
        .with_columns(pl.col("_t").cum_max().over(_G), (pl.col("home_score") - pl.col("away_score")).alias("_m"))
        # an overtime counts once its clock has run: some old games carry the start of one nobody played
        .with_columns(
            (regulation + 5 * ((pl.col("_t").max().over(_G) - regulation * 60) / _OVERTIME_SECONDS).ceil().clip(0))
            .cast(pl.Int64)
            .alias("minutes")
        )
    )


def _margin_lists(rows: pl.DataFrame, totals: pl.DataFrame) -> pl.DataFrame:
    """Each game's margin at the end of every minute, joined by commas."""
    grid = (
        totals.select(_G, "_end", pl.int_ranges(1, pl.col("minutes") + 1).alias("_minute"))
        .explode("_minute")
        .with_columns((pl.col("_minute") * 60).cast(pl.Float64).alias("_t"))
        .sort("_t", maintain_order=True)
    )
    return (
        # the last of the plays that share a clock reading is the one that counts: sort is stable, backward takes it
        grid.join_asof(
            rows.select(_G, "_t", "_m").sort("_t", maintain_order=True),
            on="_t",
            by=_G,
            strategy="backward",
            check_sortedness=False,
        )
        .sort(_G, "_minute")
        .group_by(_G, maintain_order=True)
        .agg(
            # no score is claimed for a minute the play-by-play never reached
            pl.when((pl.col("_minute") - 1) * 60 < pl.col("_end"))
            .then(pl.col("_m").fill_null(0).cast(pl.Utf8))
            .otherwise(pl.lit(""))
            .str.join(",")
            .alias("margins")
        )
    )


def margin_minutes(pbp: pl.DataFrame, *, league: str, schedule: pl.DataFrame | None = None) -> pl.DataFrame:
    """The home margin at the end of every minute of every game in a play-by-play frame.

    Args:
        pbp: ESPN play-by-play of any number of games (``load_nba_pbp`` and its three siblings).
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.
        schedule: Optional ESPN schedule with ``game_id`` and ``format_regulation_periods``, for a game played
            in another format than its season's. Without it the season decides halves or quarters.

    Returns:
        One row per game in :data:`MARGIN_MINUTES_SCHEMA`, by ``game_id``. ``margins`` holds ``minutes`` whole
        numbers joined by commas, the first being the margin after one minute and the last the final margin. A
        minute after the last play of a play-by-play that stops early is empty.
        A game with no play that carries a score and a clock has no row.

    Raises:
        ValueError: If ``league`` is not one of the four.
        KeyError: If ``pbp`` lacks a column the builder reads.

    Example:
        ::

            from sportsdataverse.nba.nba_margin_minutes import margin_minutes
            from sportsdataverse.nba import load_nba_pbp

            wall = margin_minutes(load_nba_pbp(seasons=[2026]), league="nba")
            wall["margins"][0].split(",")  # the home margin after minute 1, 2, ... 48
    """
    if league not in GAME_PAGE_LEAGUES:
        raise ValueError(f"league must be one of {GAME_PAGE_LEAGUES}, got {league!r}")
    missing = sorted(set(_PLAY_COLUMNS) - set(pbp.columns))
    if missing:
        raise KeyError(f"pbp missing columns: {missing}")

    plays = _sort_in_play_order(pbp).select(_PLAY_COLUMNS).with_columns(pl.col(_G).cast(pl.Int64))
    regulation = _REGULATION_MINUTES[league]
    rows = _timed_scores(plays, _with_periods(plays, league, schedule), regulation)
    if rows.height == 0:
        return pl.DataFrame(schema=MARGIN_MINUTES_SCHEMA)

    held = (pl.col("_t").shift(-1).over(_G).fill_null(pl.col("minutes") * 60) - pl.col("_t")).clip(lower_bound=0)
    totals = (
        rows.with_columns(held.alias("_held"))
        .group_by(_G, maintain_order=True)
        .agg(
            pl.col("season", "home_team_id", "away_team_id", "minutes").first(),
            pl.col("home_score", "away_score").last(),
            pl.col("_t").last().alias("_end"),
            pl.col("_held").filter(pl.col("_m") > 0).sum().alias("home_lead_seconds"),
            pl.col("_held").filter(pl.col("_m") < 0).sum().alias("away_lead_seconds"),
        )
    )
    return (
        totals.join(_margin_lists(rows, totals), on=_G, how="left")
        .with_columns(pl.lit(regulation).alias("regulation_minutes"))
        .sort(_G)
        .select(list(MARGIN_MINUTES_SCHEMA))
        .cast(MARGIN_MINUTES_SCHEMA)
    )
