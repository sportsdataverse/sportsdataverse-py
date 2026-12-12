"""The game excitement index pieces basketball and football share: the swings it sums, the comeback low, the ranks.

The index is Game on Paper's ``calculateGEI``: ``scale / n * sum(|home WP change|)`` over a game's ``n``
plays, the last play of a completed game swinging to the result. Basketball
(:func:`sportsdataverse.nba.nba_game_page.game_excitement`) and football
(:func:`sportsdataverse.cfb.cfb_game_excitement.cfb_game_excitement`) feed it their own WP series and
scale; the frame both return has :data:`EXCITEMENT_SCHEMA`.
"""

from __future__ import annotations

from typing import Any

import polars as pl

#: One row per game: what :func:`rank_excitement` returns.
EXCITEMENT_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int64,
    "season": pl.Int64,
    "gei": pl.Float64,
    "lead_changes": pl.Int64,
    "max_swing_pts": pl.Float64,
    "completed": pl.Boolean,
    "gei_rank": pl.Int64,
    "gei_pct": pl.Float64,
    "gei_n": pl.Int64,
    "winner_team_id": pl.Int64,
    "winner_low_wp": pl.Float64,
    "winner_low_period": pl.Int64,
    "winner_low_clock": pl.String,
}
#: The comeback-low keys :func:`winner_low` returns (appended last, after the ranks).
WINNER_LOW = ("winner_team_id", "winner_low_wp", "winner_low_period", "winner_low_clock")
_RANKS = ("gei_rank", "gei_pct", "gei_n")


def gei_steps(wp: pl.Series, prior: float, final: float | None) -> pl.Series:
    """Each play's absolute home WP change, the first from ``prior``; the last play goes to ``final`` when given.

    ``wp`` is the home WP after each play, in play order. A null WP leaves both steps that touch it null,
    and ``sum`` / ``max`` skip them.
    """
    if final is not None and wp.len():
        wp = wp.clone().scatter(wp.len() - 1, final)
    return (wp - wp.shift(n=1, fill_value=prior)).abs()


def winner_low(scored: pl.DataFrame, wp: pl.Series, final: float | None) -> dict[str, Any]:
    """The comeback low: all ``None`` unless ``final`` is a win (1.0) or a loss (0.0) for the home side.

    Reads ``home_team_id`` / ``away_team_id`` (the first row), ``period_number`` and
    ``clock_display_value`` from ``scored``; a column it lacks gives ``None``. ``wp`` is the home WP after
    each of ``scored``'s plays.
    """
    home_won = final == 1.0
    won = wp if home_won else 1.0 - wp
    i = won.arg_min()  # the earliest play at the low; None when every WP is null
    if final not in (0.0, 1.0) or i is None:
        return dict.fromkeys(WINNER_LOW)

    def at(c: str, row: int) -> Any:
        return scored[c][row] if c in scored.columns else None

    team, period = at("home_team_id" if home_won else "away_team_id", 0), at("period_number", i)
    return {
        "winner_team_id": None if team is None else int(team),
        "winner_low_wp": float(won[i]),
        "winner_low_period": None if period is None else int(period),
        "winner_low_clock": at("clock_display_value", i),
    }


def rank_excitement(rows: list[dict[str, Any]]) -> pl.DataFrame:
    """Rank one row per game within its season: :data:`EXCITEMENT_SCHEMA`, sorted by ``season`` then ``game_id``.

    Each row carries every :data:`EXCITEMENT_SCHEMA` key but the ranks. Only completed games with a GEI
    are ranked; the ranks are null on the rest.
    """
    out = pl.DataFrame(rows, schema={k: v for k, v in EXCITEMENT_SCHEMA.items() if k not in _RANKS})
    q = (pl.col("completed") == True) & pl.col("gei").is_not_null()
    gei = pl.when(q).then(pl.col("gei"))
    return (
        out.with_columns(
            gei.rank(method="min", descending=True).over("season").cast(pl.Int64).alias("gei_rank"),
            (gei.rank(method="max") / q.sum()).over("season").alias("gei_pct"),
            pl.when(q).then(q.sum().over("season")).cast(pl.Int64).alias("gei_n"),
        )
        .select(list(EXCITEMENT_SCHEMA))
        .sort("season", "game_id")
    )
