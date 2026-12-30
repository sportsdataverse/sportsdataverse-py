"""Shot-zone classification for the NBA v3 engine (pbpstats-core aligned)."""

from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse._common.shot_rim import is_rim, is_unlocated, rim_distance_ft

SHOT_ZONES: list[str] = [
    "restricted_area",
    "in_the_paint_non_ra",
    "mid_range",
    "corner_3",
    "above_the_break_3",
]

#: The ``|x_legacy|`` a corner three must reach, by stats.nba.com ``LeagueID``. The NBA's corner line, which the
#: Summer League and G League share, is 22 ft out. The WNBA's was 19 ft 9 in, then 20 ft 6.25 in, and since 2013
#: its corner threes still start under 22 ft, so there the band test (``y_legacy <= 87.5``) stands alone.
_CORNER_MIN_ABS_X: dict[str, float] = {"00": 220.0, "10": 0.0, "15": 220.0, "20": 220.0}


def add_shot_zones(enhanced_pbp: pl.DataFrame, *, corner_min_abs_x: float = 220) -> pl.DataFrame:
    """Add shot-zone classification to enhanced PBP.

    Classifies field-goal attempts into NBA zones per pbpstats-core rules:
    - 3PT shots: ``corner_3`` if ``|x_legacy| >= 220`` **and**
      ``y_legacy <= 87.5``; else ``above_the_break_3``.
    - 2PT shots: ``restricted_area`` if at the rim (:func:`sportsdataverse._common.shot_rim.is_rim` on
      :func:`~sportsdataverse._common.shot_rim.rim_distance_ft`: under 4 ft by the whole-foot ``shot_distance``
      where it reads 3 or under or 5 or over, else from ``x_legacy`` / ``y_legacy``; with neither, a dunk, layup,
      tip-in or finger-roll ``sub_type``); else
      ``in_the_paint_non_ra`` if ``shot_distance < 8``
      **and** ``|x_legacy| <= 80``; else ``mid_range``.
    - All other event types: ``null``.

    Through 2009-10 (the WNBA: 2010) the feed files a shot whose location was not recorded at ``(0, 0)``. With
    ``game_id`` in the frame, such a shot is ``restricted_area`` only when its ``sub_type`` is a rim shot, and
    otherwise takes the zone of a shot with no location: ``mid_range``, or ``above_the_break_3`` for a three
    (:func:`~sportsdataverse._common.shot_rim.is_unlocated`).

    Args:
        enhanced_pbp: Enhanced PBP frame from :func:`enhanced_pbp_from_payload`,
            with columns ``is_field_goal``, ``shot_value``, ``shot_distance``,
            ``x_legacy``, ``y_legacy`` (and, if present, ``sub_type`` for a shot with no distance and
            ``game_id`` for the season of a ``(0, 0)`` shot).
        corner_min_abs_x: The ``|x_legacy|`` a corner three must reach (``220``, the NBA's
            22 ft corner). ``0`` keeps the band test alone (``y_legacy <= 87.5``), for a line
            whose corner sits nearer than 22 ft (the WNBA's, 19 ft 9 in to 22 ft).

    Returns:
        Frame with appended ``shot_zone`` column (Utf8, null on non-FG events).
        Null-safe: empty input returns zero-row frame with the column schema.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_shot_zones import add_shot_zones
            pbp = enhanced_pbp_from_payload(payload_dict)
            pbp_zones = add_shot_zones(pbp)
            print(pbp_zones[["shot_distance", "shot_zone"]].head())

        See Also:
            * `enhanced_pbp_from_payload` -- the Phase-1 engine
                that produces the input frame.
    """
    if enhanced_pbp.is_empty():
        return enhanced_pbp.with_columns(pl.lit(None, dtype=pl.Utf8).alias("shot_zone"))

    x = pl.col("x_legacy").abs()
    dist = pl.col("shot_distance")
    unlocated = is_unlocated(enhanced_pbp.columns)
    shot_type = pl.col("sub_type") if "sub_type" in enhanced_pbp.columns else None
    rim = is_rim(rim_distance_ft(enhanced_pbp.columns), shot_type)
    is_fg = pl.col("is_field_goal") == 1
    is_three = pl.col("shot_value") == 3

    zone = (
        pl.when(~is_fg)
        .then(None)
        .when(is_three & (x >= corner_min_abs_x) & (pl.col("y_legacy") <= 87.5) & unlocated.not_())
        .then(pl.lit("corner_3"))
        .when(is_three)
        .then(pl.lit("above_the_break_3"))
        .when(rim)
        .then(pl.lit("restricted_area"))
        .when((dist < 8) & (x <= 80) & unlocated.not_())
        .then(pl.lit("in_the_paint_non_ra"))
        .otherwise(pl.lit("mid_range"))
        .alias("shot_zone")
    )

    return enhanced_pbp.with_columns(zone)


# ---------------------------------------------------------------------------
# Network fetcher (module-level so tests can monkeypatch it)
# ---------------------------------------------------------------------------


def _fetch_pbp(game_id: str, league_id: str = "00") -> dict:
    """Fetch raw play-by-play v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (accepted for API symmetry; not forwarded
            to ``nba_stats_playbyplayv3`` which does not expose it).

    Returns:
        Raw ``dict`` from ``nba_stats_playbyplayv3``.
    """
    # Share the enhanced parser's envelope checks, including missing actions before tipoff.
    from sportsdataverse.nba.nba_enhanced_pbp import _fetch_pbp as fetch_v3

    return fetch_v3(game_id, league_id)


# ---------------------------------------------------------------------------
# Public fetcher
# ---------------------------------------------------------------------------


def nba_shot_zones(
    game_id: str,
    league_id: str = "00",
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch enhanced play-by-play and classify every field-goal attempt by shot zone.

    Makes a single live network call to ``nba_stats_playbyplayv3``, then
    chains :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`
    and :func:`add_shot_zones` to produce a tidy FG-only frame annotated with
    the pbpstats-core shot-zone classification.

    The module-level fetcher (:func:`_fetch_pbp`) is monkeypatchable for
    offline tests.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: ``"00"`` (NBA, the default), ``"10"`` (WNBA), ``"15"`` (Summer League) or
            ``"20"`` (G League). It sets the corner line: a WNBA corner three can sit nearer than
            the NBA's 22 ft, so it is told by its band alone (``y_legacy <= 87.5``).
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of :class:`polars.DataFrame`.

    Returns:
        Polars (or pandas) DataFrame: the enhanced PBP filtered to field-goal
        attempts (``is_field_goal == 1``) with an appended ``shot_zone`` column.
        Empty or malformed payloads return a zero-row frame.

    Raises:
        ValueError: If ``league_id`` is not one of the four above.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_shot_zones import nba_shot_zones
            df = nba_shot_zones("0022200001")
            print(df[["shot_distance", "shot_zone"]].head())

        Pandas output::

            df_pd = nba_shot_zones("0022200001", return_as_pandas=True)
            print(type(df_pd))

        Zone frequency table::

            import polars as pl
            print(df.group_by("shot_zone").len().sort("len", descending=True))

        See Also:
            * `nba_api`_ -- reference Python client for stats.nba.com
            * `hoopR`_ -- R package providing equivalent shot-chart utilities

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    if league_id not in _CORNER_MIN_ABS_X:
        raise ValueError(f"league_id must be one of {sorted(_CORNER_MIN_ABS_X)}; got {league_id!r}")
    payload = _fetch_pbp(game_id, league_id)
    enh = enhanced_pbp_from_payload(payload, league_id=league_id)
    df = add_shot_zones(enh, corner_min_abs_x=_CORNER_MIN_ABS_X[league_id])

    # Return only field-goal rows (is_field_goal == 1)
    if df.height > 0 and "is_field_goal" in df.columns:
        df = df.filter(pl.col("is_field_goal") == 1)

    if return_as_pandas:
        return df.to_pandas()
    return df
