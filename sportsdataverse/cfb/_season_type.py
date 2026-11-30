"""``season_type`` / ``season_type_id`` / ``is_postseason`` for the CFB game-level loaders.

ESPN restarts the week number at 1 for the postseason (and lower-division playoffs run in
postseason weeks that overlap the regular-season numbers), so ``week <= N`` alone is not a
"through week N" filter. The play-by-play, model play-by-play, drives, team-box and player-box
loaders attach the schedule's season type so a caller can filter on ``season_type == "regular"``
first; the values and dtypes are exactly :func:`~sportsdataverse.cfb.load_cfb_schedule`'s.

ESPN also labels some FCS, Division II and Division III playoff rounds "regular" (the FCS rounds
before the semifinals in most seasons since at least 2014), so ``season_type`` alone does not
mark them. ``is_postseason`` does: it is True for a postseason season type and for a game whose
schedule ``notes`` names one of those NCAA championship brackets. Where the notes are blank (the FCS rounds in
2016-2018, a few games in 2008, 2013 and 2014) it reads False: a known gap, not fixable from the notes.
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

#: Season types that are a postseason: 3, and 2020's spring postseason (6).
_POSTSEASON_IDS = [3, 6]
#: Schedule ``notes`` of the FCS (I-AA), Division II and Division III championship brackets, in
#: ESPN's spellings since 2004 ("IAA PLAYOFFS", "NCAA DIVISION I FOOTBALL CHAMPIONSHIP - FIRST
#: ROUND", "FCS Championship - Quarterfinals", "Division III Championship - Third Round", ...).
#: Anchored, so a conference title game ("SWAC Championship") does not match.
_PLAYOFF_NOTES = r"(?i)^(fcs|ncaa divisi?on i football|division iii?) championship|^iaa playoffs"

_COLUMNS = {"season_type": pl.String, "season_type_id": pl.Int64, "is_postseason": pl.Boolean}


def _attach_season_type(df: pl.DataFrame) -> pl.DataFrame:
    """Add the schedule's ``season_type`` (String), ``season_type_id`` (Int64) and ``is_postseason`` (Boolean).

    Joined on ``game_id``. A frame whose rows all carry the three columns already (a release that
    ships them) is only cast to these dtypes. Otherwise every row takes the schedule's values; a
    game the schedule does not carry keeps the pair it shipped, else falls back to the
    play-by-play's own ``seasonType`` when the frame has it, else stays null, and its
    ``is_postseason`` (when not shipped) is whether that season type is a postseason one.
    """
    base = df.with_columns(
        pl.col(c).cast(t) if c in df.columns else pl.lit(None, t).alias(c) for c, t in _COLUMNS.items()
    )
    if base.select(pl.sum_horizontal(pl.col(*_COLUMNS).null_count())).item() == 0:  # empty, or every row complete
        return base
    seasons = sorted(df["season"].drop_nulls().unique().to_list())
    sched = (
        load_cfb_schedule(seasons)
        .with_columns(
            is_postseason=pl.col("season_type_id").is_in(_POSTSEASON_IDS)
            | pl.col("notes").str.contains(_PLAYOFF_NOTES).fill_null(False)
        )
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
    post = (
        pl.when(pl.col("_sched_is_postseason").is_not_null())
        .then("_sched_is_postseason")
        .when(pl.col("is_postseason").is_not_null())
        .then("is_postseason")
        .otherwise(type_id.is_in(_POSTSEASON_IDS))  # null season type -> null
    )
    return (
        base.join(sched, on="game_id", how="left", maintain_order="left")
        .with_columns(
            season_type_id=type_id.cast(pl.Int64),
            season_type=label.cast(pl.String),
            is_postseason=post.cast(pl.Boolean),
        )
        .drop(*(f"_sched_{c}" for c in _COLUMNS))
    )
