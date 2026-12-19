"""Read the scoring side of a touchdown with a try on the same ESPN row."""

from __future__ import annotations

import polars as pl


def touchdown_by_start_team(plays: pl.DataFrame) -> pl.Expr:
    """Return null when the scoreboard cannot identify a unique touchdown scorer.

    A bundled try can lift the touchdown to seven or eight points. A return
    on the try gives the other side two, but the team with six owns the try.
    Use only on touchdown rows, never on a separate extra-point snap.
    """
    columns = {
        "homeScore",
        "awayScore",
        "start.homeScore",
        "start.awayScore",
        "homeTeamId",
        "awayTeamId",
        "start.pos_team.id",
    }
    if not columns.issubset(plays.columns):
        return pl.lit(None, dtype=pl.Boolean)

    def numeric(name: str) -> pl.Expr:
        return pl.col(name).cast(pl.Int64, strict=False)

    home = numeric("homeScore") - numeric("start.homeScore")
    away = numeric("awayScore") - numeric("start.awayScore")
    start = numeric("start.pos_team.id")
    is_home = start == numeric("homeTeamId")
    is_away = start == numeric("awayTeamId")

    def scored(points: pl.Expr, other: pl.Expr) -> pl.Expr:
        return (points.is_between(6, 8) & (other == 0)) | ((points == 6) & (other == 2))

    return (
        pl.when((is_home ^ is_away) & scored(home, away))
        .then(is_home)
        .when((is_home ^ is_away) & scored(away, home))
        .then(is_away)
    )
