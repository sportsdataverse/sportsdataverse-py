"""Pitch-level feature substrate — the sole ``mlb_statcast_search`` consumer.

Every one of the seven pitching models (T6.1) reads the tidy per-pitch frame
built here instead of re-parsing the raw Savant CSV. :func:`pitch_features`
adds physics standardization + location-vs-zone features;
:func:`add_sequence_features` layers on within-game sequence, times-through-
order, and cumulative-workload features. Run value is Savant's own per-pitch
``delta_run_exp`` — passed through unchanged as ``run_value``, per the spine's
"one run-value label" design (see ``sportsdataverse.mlb.mlb_run_expectancy``
for the sibling RE24 spine that this label is intentionally decoupled from).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.mlb._savant_eras import season_expr
from sportsdataverse.mlb.mlb_hitting_constants import MLB_SEASON_TYPE_GAME_TYPES

if TYPE_CHECKING:  # pragma: no cover -- annotation-only imports
    import pandas as pd

__all__ = ["pitch_features", "add_sequence_features"]

#: id columns pinned to Int64 at the substrate boundary (join-key discipline).
_ID_INT: tuple = ("pitcher", "batter", "game_pk", "at_bat_number", "pitch_number", "balls", "strikes", "inning")

#: raw physics columns standardized within ``pitcher`` and season -> their z-score name.
#: The season is in the key because Savant's velocity / release-point / spin source changed in
#: 2017 (PITCHf/x at 50 ft adjusted to release -> TrackMan at release, about +0.5-1 mph;
#: rules/mlb.yaml#mlb-2017-release-speed-statcast): a pitcher's 2016 and 2017 pitches must
#: never share one mean.
_STD_ZNAME: dict = {
    "release_speed": "velo_z",
    "release_spin_rate": "spin_z",
    "pfx_x": "pfx_x_z",
    "pfx_z": "pfx_z_z",
    "release_pos_x": "release_pos_x_z",
    "release_pos_z": "release_pos_z_z",
    "release_extension": "extension_z",
}

#: full output schema (input columns are passed through; these are the columns
#: :func:`pitch_features` adds) -- used to build the zero-row empty frame.
_ADDED_SCHEMA: dict = {
    "velo_z": pl.Float64,
    "spin_z": pl.Float64,
    "pfx_x_z": pl.Float64,
    "pfx_z_z": pl.Float64,
    "release_pos_x_z": pl.Float64,
    "release_pos_z_z": pl.Float64,
    "extension_z": pl.Float64,
    "run_value": pl.Float64,
    "plate_x_abs": pl.Float64,
    "plate_z_norm": pl.Float64,
    "in_zone": pl.Int8,
    "dist_from_heart": pl.Float64,
}

#: sequence-feature schema added by :func:`add_sequence_features`.
_SEQ_SCHEMA: dict = {
    "prev_pitch_type": pl.Utf8,
    "prev_release_pos_x": pl.Float64,
    "prev_release_pos_z": pl.Float64,
    "prev_plate_x": pl.Float64,
    "prev_plate_z": pl.Float64,
    "cum_pitches_game": pl.Int64,
    "batter_faced_index": pl.Int64,
    "times_through_order": pl.Int64,
}


def _standardize(
    col: str,
    keys: list[str | pl.Expr],
    reference: pl.Expr | None = None,
    fallback: pl.Expr | None = None,
) -> pl.Expr:
    """z-score ``col`` within ``keys``, with the mean and SD taken over ``reference`` rows only.

    ``reference`` is a boolean expression; a group with no reference row uses
    its ``fallback`` rows (when given and present), else all of its rows. ``None`` uses every row (the frame has no
    ``game_type`` to pick a baseline from).
    """
    base = pl.col(col)
    if reference is not None:
        use = pl.when(reference.any().over(keys)).then(reference)
        if fallback is not None:
            use = use.when(fallback.any().over(keys)).then(fallback)
        use = use.otherwise(pl.lit(True))
        base = pl.when(use).then(pl.col(col))
    mu = base.mean().over(keys)
    sd = base.std().over(keys)
    return pl.when(sd > 0).then((pl.col(col) - mu) / sd).otherwise(0.0).alias(_STD_ZNAME[col])


def _empty_features(base_schema: dict | None = None) -> pl.DataFrame:
    schema = dict(base_schema or {})
    schema.update(_ADDED_SCHEMA)
    return pl.DataFrame(schema=schema)


def _empty_sequence(base_schema: dict | None = None) -> pl.DataFrame:
    schema = dict(base_schema or {})
    schema.update(_ADDED_SCHEMA)
    schema.update(_SEQ_SCHEMA)
    return pl.DataFrame(schema=schema)


def pitch_features(pitches: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Build the per-pitch feature substrate every pitching model consumes.

    Standardizes physics (velocity/spin/movement/release/extension) within
    ``pitcher`` and season (``game_year``, else the year of ``game_date``),
    derives strike-zone-relative location features, pins id columns to
    ``Int64``, and passes Savant's per-pitch ``delta_run_exp`` through
    unchanged as ``run_value`` (the single run-value label used by
    Stuff+/Command+/TTO/tunneling). The season is part of the standardization
    key because Savant's ``release_speed`` (and release point / spin) switched
    from PITCHf/x readings at 50 ft to TrackMan readings at release in 2017, a
    level shift of about +0.5-1 mph
    (``rules/mlb.yaml#mlb-2017-release-speed-statcast``); pooling a pitcher's
    2016 and 2017 pitches in one mean would read the source change as a
    velocity change. A frame with neither season column standardizes within
    ``pitcher`` alone.

    When the frame carries Savant's ``game_type``, the mean and SD come from
    the pitcher's REGULAR-season pitches (``game_type == "R"``) and are applied
    to every row. Spring-training and exhibition velocities, thrown while a
    pitcher is still ramping up, therefore never move his regular-season
    z-scores, and a postseason pitch is measured against his regular-season
    baseline. A pitcher-season with no regular-season pitch is standardized
    on its postseason pitches (``F``/``D``/``L``/``W``), and one with neither
    over all its own rows, spring training included. Every row and every input column (``game_type``
    included) is kept: the substrate feeds both the regular-season and the
    postseason tables, and each model builder selects its season type with
    :func:`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`.

    Args:
        pitches: Raw Savant pitch frame (e.g. from
            :func:`sportsdataverse.mlb.mlb_statcast_search`), one row per
            pitch, carrying ``pitcher``, ``release_speed``,
            ``release_spin_rate``, ``pfx_x``, ``pfx_z``, ``release_pos_x``,
            ``release_pos_z``, ``release_extension``, ``plate_x``,
            ``plate_z``, ``sz_top``, ``sz_bot``, ``delta_run_exp``.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        One row per pitch with the input columns plus ``velo_z``, ``spin_z``,
        ``pfx_x_z``, ``pfx_z_z``, ``release_pos_x_z``, ``release_pos_z_z``,
        ``extension_z`` (standardized within ``pitcher`` and season, against
        the regular-season pitches when ``game_type`` is present), ``plate_z_norm``,
        ``plate_x_abs``, ``in_zone``, ``dist_from_heart``, and ``run_value``.
        Empty/malformed input returns a zero-row frame carrying the added
        schema.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_statcast_search
            from sportsdataverse.mlb.mlb_pitch_features import pitch_features
            raw = mlb_statcast_search("2024-06-15", "2024-06-15", player_type="pitcher")
            feats = pitch_features(raw)
            print(feats.select("pitch_type", "in_zone", "run_value").head())

        Pipeline next step::

            feats.filter(pl.col("in_zone") == 1).group_by("pitch_type").agg(pl.col("run_value").mean())

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    if pitches is None or pitches.height == 0:
        out = _empty_features(pitches.schema if pitches is not None else None)
        return out.to_pandas() if return_as_pandas else out

    df = pitches.with_columns([pl.col(c).cast(pl.Int64) for c in _ID_INT if c in pitches.columns])
    season = season_expr(df.columns)
    keys: list[str | pl.Expr] = ["pitcher"] if season is None else ["pitcher", season]
    # Regular-season baseline: spring-training / exhibition velocities (pitchers
    # still ramping up) must not move a pitcher's regular-season mean, and a
    # postseason pitch is measured against the same regular-season baseline.
    # A pitcher-season with no regular-season pitch is measured against its
    # postseason pitches, never its spring training / exhibition ones.
    reference = fallback = None
    if "game_type" in df.columns:
        gt = pl.col("game_type").cast(pl.String)
        reference = gt.is_in(list(MLB_SEASON_TYPE_GAME_TYPES["regular"]))
        fallback = gt.is_in(list(MLB_SEASON_TYPE_GAME_TYPES["postseason"]))
    df = df.with_columns([_standardize(c, keys, reference, fallback) for c in _STD_ZNAME if c in df.columns])

    zone_h = pl.col("sz_top") - pl.col("sz_bot")
    df = df.with_columns(
        pl.col("delta_run_exp").alias("run_value"),
        pl.col("plate_x").abs().alias("plate_x_abs"),
        pl.when(zone_h > 0).then((pl.col("plate_z") - pl.col("sz_bot")) / zone_h).otherwise(None).alias("plate_z_norm"),
    )
    df = df.with_columns(
        ((pl.col("plate_x_abs") <= 0.83) & (pl.col("plate_z_norm") >= 0.0) & (pl.col("plate_z_norm") <= 1.0))
        .cast(pl.Int8)
        .alias("in_zone"),
        ((pl.col("plate_x_abs") ** 2 + (pl.col("plate_z_norm") - 0.5) ** 2) ** 0.5).alias("dist_from_heart"),
    )
    return df.to_pandas() if return_as_pandas else df


def add_sequence_features(feats: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Add within-game sequence, times-through-order, and workload features.

    Consumes the output of :func:`pitch_features`. Within each plate
    appearance (``game_pk``, ``pitcher``, ``at_bat_number``, sorted by
    ``pitch_number``), adds ``prev_pitch_type``/``prev_release_pos_x``/
    ``prev_release_pos_z``/``prev_plate_x``/``prev_plate_z`` via
    ``shift(1)``. A gap, a repeated pitch number on either side of a
    transition, or a batter change leaves these lags null. Workload
    features still count the input observations. Within each game (``game_pk``, ``pitcher``, sorted by
    ``at_bat_number`` then ``pitch_number``), adds ``cum_pitches_game``
    (running pitch count), ``batter_faced_index`` (distinct-``at_bat_number``
    rank), and ``times_through_order`` (``min(3, (batter_faced_index-1)//9+1)``).
    Every lag/rank is ``.over(...)`` scoped to avoid cross-game leakage.

    Args:
        feats: Output of :func:`pitch_features`.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``feats`` plus the sequence/TTO/workload columns described above.
        Empty input returns a zero-row frame carrying the full schema.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_pitch_features import pitch_features, add_sequence_features
            feats = add_sequence_features(pitch_features(raw))
            print(feats.select("times_through_order", "cum_pitches_game").tail())

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    if feats is None or feats.height == 0:
        out = _empty_sequence(feats.schema if feats is not None else None)
        return out.to_pandas() if return_as_pandas else out

    df = feats.sort(["game_pk", "pitcher", "at_bat_number", "pitch_number"])

    pa_keys: list[str] = ["game_pk", "pitcher", "at_bat_number"]
    # Sorted neighbors are not necessarily consecutive pitches. Neither
    # endpoint may be ambiguous, even if the duplicate sorts after this row.
    number = pl.col("pitch_number")
    adjacent = (number.diff() == 1) & number.is_unique() & number.is_unique().shift(1)
    if "batter" in df.columns:
        adjacent &= pl.col("batter") == pl.col("batter").shift(1)
    valid = df.select(pl.all_horizontal(pl.col(pa_keys).is_not_null()) & adjacent.over(pa_keys)).to_series()
    df = df.with_columns(
        pl.when(valid).then(pl.col(name).shift(1).over(pa_keys)).alias(f"prev_{name}")
        for name in ("pitch_type", "release_pos_x", "release_pos_z", "plate_x", "plate_z")
    )

    game_keys: list[str] = ["game_pk", "pitcher"]
    df = df.with_columns(
        (pl.col("pitch_number").cum_count().over(game_keys)).alias("cum_pitches_game"),
        (pl.col("at_bat_number").rank(method="dense").over(game_keys)).cast(pl.Int64).alias("batter_faced_index"),
    )
    df = df.with_columns(
        (((pl.col("batter_faced_index") - 1) // 9 + 1).clip(1, 3)).alias("times_through_order"),
    )
    return df.to_pandas() if return_as_pandas else df
