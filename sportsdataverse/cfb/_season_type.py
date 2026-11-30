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

    A frame whose rows all carry both columns already (a release that ships them) is only cast
    to the schedule dtypes. Otherwise every row takes the schedule's pair; a game the schedule
    does not carry keeps the pair it shipped, else falls back to the play-by-play's own
    ``seasonType`` when the frame has it, else stays null.
    """
    base = df.with_columns(
        pl.col(c).cast(t) if c in df.columns else pl.lit(None, t).alias(c) for c, t in _COLUMNS.items()
    )
    if base.select(pl.sum_horizontal(pl.col(*_COLUMNS).null_count())).item() == 0:  # empty, or every row complete
        return base
    seasons = sorted(df["season"].drop_nulls().unique().to_list())
    sched = (
        load_cfb_schedule(seasons)
        .select("game_id", *_COLUMNS)
        .unique("game_id", keep="first", maintain_order=True)
        .rename({c: f"_sched_{c}" for c in _COLUMNS})
    )
    # One dtype per id, checked before the join and never cast to make it match.
    if df.schema["game_id"] != sched.schema["game_id"]:
        raise TypeError(f"game_id dtype {df.schema['game_id']} does not match the schedule's {sched.schema['game_id']}")
    own_id = pl.col("seasonType").cast(pl.Int64, strict=False) if "seasonType" in df.columns else pl.lit(None, pl.Int64)
    # schedule first, then a complete shipped pair, then the row's own seasonType (+ its label)
    from_sched = pl.col("_sched_season_type_id").is_not_null()
    shipped = pl.col("season_type_id").is_not_null() & pl.col("season_type").is_not_null()
    type_id = pl.when(from_sched).then("_sched_season_type_id").when(shipped).then("season_type_id").otherwise(own_id)
    label = (
        pl.when(from_sched)
        .then("_sched_season_type")
        .when(shipped)
        .then("season_type")
        .otherwise(type_id.replace_strict(CFB_SEASON_TYPE_LABELS, default=None, return_dtype=pl.String))
    )
    return (
        base.join(sched, on="game_id", how="left", maintain_order="left")
        .with_columns(season_type_id=type_id.cast(pl.Int64), season_type=label.cast(pl.String))
        .drop("_sched_season_type", "_sched_season_type_id")
    )
