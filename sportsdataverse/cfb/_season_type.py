"""``season_type`` / ``season_type_id`` for the CFB play-by-play and player-box loaders.

ESPN restarts the week number at 1 for the postseason (and lower-division playoffs run in
postseason weeks that overlap the regular-season numbers), so ``week <= N`` alone is not a
"through week N" filter. The loaders attach the schedule's season type so a caller can
filter on ``season_type == "regular"`` first. The values and dtypes are exactly
:func:`~sportsdataverse.cfb.load_cfb_schedule`'s, because they come from it.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.cfb.cfb_loaders import load_cfb_schedule

#: ESPN's season-type integers (``/seasons/{year}/types``) and the schedule's labels for them.
#: 5 and 6 are 2020's spring season only.
CFB_SEASON_TYPE_LABELS = {
    1: "preseason",
    2: "regular",
    3: "postseason",
    4: "offseason",
    5: "spring_regular",
    6: "spring_postseason",
}

_COLUMNS = {"season_type": pl.String, "season_type_id": pl.Int64}


def _attach_season_type(df: pl.DataFrame) -> pl.DataFrame:
    """Add the schedule's ``season_type`` (String) and ``season_type_id`` (Int64) by ``game_id``.

    A release that already ships both columns keeps them (cast to the schedule dtypes). A game
    the schedule does not carry falls back to the play-by-play's own ``seasonType`` when the
    frame has it, and stays null otherwise.
    """
    if {"season_type", "season_type_id"} <= set(df.columns) or df.is_empty():
        return df.with_columns(
            pl.col(c).cast(t) if c in df.columns else pl.lit(None, t).alias(c) for c, t in _COLUMNS.items()
        )
    seasons = sorted(df["season"].drop_nulls().unique().to_list())
    sched = load_cfb_schedule(seasons).select("game_id", *_COLUMNS).unique("game_id", keep="first", maintain_order=True)
    # One dtype per id, checked before the join and never cast to make it match.
    if df.schema["game_id"] != sched.schema["game_id"]:
        raise TypeError(f"game_id dtype {df.schema['game_id']} does not match the schedule's {sched.schema['game_id']}")
    out = df.drop(*_COLUMNS, strict=False).join(sched, on="game_id", how="left", maintain_order="left")
    out = out.with_columns(pl.col(c).cast(t) for c, t in _COLUMNS.items())
    if "seasonType" in out.columns:
        out = out.with_columns(
            season_type_id=pl.coalesce("season_type_id", pl.col("seasonType").cast(pl.Int64, strict=False))
        ).with_columns(
            season_type=pl.coalesce(
                "season_type",
                pl.col("season_type_id").replace_strict(CFB_SEASON_TYPE_LABELS, default=None, return_dtype=pl.String),
            )
        )
    return out
