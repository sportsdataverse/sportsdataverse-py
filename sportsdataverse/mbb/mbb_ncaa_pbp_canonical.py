"""Canonical columns for the stats.ncaa.org play-by-play release (``ncaa_{mbb,wbb}_pbp``).

:func:`ncaa_pbp_canonical` adds, without touching an existing column, the names the NBA play-by-play
already uses, so one consumer reads both leagues:

* ``order_index`` (1..n per contest, the release's row order, which is game order),
  ``possession_number`` (``poss_num``) and ``seconds_remaining`` in the period (from ``clock``);
* the team ids as Int64 ESPN ids (``home_team_id``, ``away_team_id``, ``offense_team_id``,
  ``defense_team_id``; null for a non-Division I team, which has no ESPN id) and ``is_home_offense``;
* the five players of each side by role, ``off_player_{1..5}_id`` / ``def_player_{1..5}_id`` (the
  stats.ncaa.org player ids, String, as in ``{home,away}_{n}_player_id``);
* the event Booleans of ``nba_enhanced_pbp``: ``is_field_goal``, ``is_made_shot``, ``is_missed_shot``,
  ``is_free_throw``, ``is_rebound``, ``is_turnover``, ``is_foul``, ``is_substitution``,
  ``is_jump_ball`` and ``is_timeout``.

The release already carries the play-description tags (``is_fastbreak``, ``is_paint``, ``assist_player``,
``foul_class``, ``turnover_type``, ...), so they are left as they are.

The offense is the possession team (``poss_team``), so a defensive rebound belongs to the
possession it ends; a row with no ``poss_team`` has no offense, defense or player slots. A shot is
a row with a ``made`` / ``missed`` result that is not a free throw; that includes the few shots
the parse leaves without a type (``"NAME made 2PTR"``), whose ``shot_value`` is null. ``is_foul``
marks the fouler's row (``Commits Foul``), not the fouled player's ``Draw Foul`` row, so a foul
counts once. The flags read the parsed ``event_type`` / ``event_result``: where the parse left the
player's name inside ``event_type`` (most of the 2010 season, a few rows in others) they are
False, except ``is_timeout`` and ``is_jump_ball``, which match a substring.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["ncaa_pbp_canonical", "ncaa_pbp_shot_locations"]

_SLOTS = range(1, 6)
_REBOUNDS = ("Offensive Rebound", "Defensive Rebound", "Deadball Rebound")
_SUBSTITUTIONS = ("Enters Game", "Leaves Game")
#: The release columns the function reads.
_NEEDED = (
    "contest_id",
    "clock",
    "poss_num",
    "poss_team",
    "home",
    "away",
    "home_espn_team_id",
    "away_espn_team_id",
    "event_type",
    "event_result",
    *(f"{side}_{n}_player_id" for side in ("home", "away") for n in _SLOTS),
)


def ncaa_pbp_canonical(pbp: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Add the canonical cross-league columns to ``ncaa_{mbb,wbb}_pbp`` rows.

    The returns table describes each column; the module docstring
    (:mod:`sportsdataverse.mbb.mbb_ncaa_pbp_canonical`) gives the rules behind them. Existing columns
    are kept; a column of the same name is replaced, so the function can run twice.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows, whole contests in the release's row
            order (``order_index`` numbers the rows as given).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``pbp`` with the canonical columns appended. Empty input gives zero rows with them.

    Raises:
        ValueError: If a column the function reads is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb import load_ncaa_mbb_pbp, ncaa_pbp_canonical
            pbp = ncaa_pbp_canonical(load_ncaa_mbb_pbp(2025))
            pbp.filter(pl.col("is_field_goal") == True).group_by("offense_team_id").len()

    See Also:
        * `hoopR`_ -- the R loaders for the men's release
        * `wehoop`_ -- the R loaders for the women's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    missing = [c for c in _NEEDED if c not in pbp.columns]
    if missing:
        raise ValueError(f"ncaa_pbp_canonical: missing column(s) {missing}")
    etype, result = pl.col("event_type"), pl.col("event_result")
    home_off = pl.col("poss_team") == pl.col("home")
    # null-safe branches: a null poss_team gives null ids and slots, never the away side by default
    home_ball, away_ball = home_off == True, home_off == False
    home_id = pl.col("home_espn_team_id").cast(pl.Int64)
    away_id = pl.col("away_espn_team_id").cast(pl.Int64)
    mins = pl.col("clock").str.extract(r"^(\d+):", 1).cast(pl.Float64)
    secs = pl.col("clock").str.extract(r":(\d+(?:\.\d+)?)$", 1).cast(pl.Float64)
    is_fg = result.is_in(["made", "missed"]).fill_null(False) & (etype != "Free Throw").fill_null(True)
    out = pbp.with_columns(
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).over("contest_id").alias("order_index"),
        pl.col("poss_num").cast(pl.Int64).alias("possession_number"),
        (mins * 60 + secs).alias("seconds_remaining"),
        home_id.alias("home_team_id"),
        away_id.alias("away_team_id"),
        pl.when(home_ball).then(home_id).when(away_ball).then(away_id).alias("offense_team_id"),
        pl.when(home_ball).then(away_id).when(away_ball).then(home_id).alias("defense_team_id"),
        home_off.alias("is_home_offense"),
        *(
            pl.when(home_ball)
            .then(pl.col(f"{own}_{n}_player_id"))
            .when(away_ball)
            .then(pl.col(f"{other}_{n}_player_id"))
            .cast(pl.Utf8)
            .alias(f"{role}_player_{n}_id")
            for role, own, other in (("off", "home", "away"), ("def", "away", "home"))
            for n in _SLOTS
        ),
        is_fg.alias("is_field_goal"),
        (is_fg & (result == "made")).alias("is_made_shot"),
        (is_fg & (result == "missed")).alias("is_missed_shot"),
        (etype == "Free Throw").fill_null(False).alias("is_free_throw"),
        etype.is_in(_REBOUNDS).fill_null(False).alias("is_rebound"),
        (etype == "Turnover").fill_null(False).alias("is_turnover"),
        (etype == "Commits Foul").fill_null(False).alias("is_foul"),
        etype.is_in(_SUBSTITUTIONS).fill_null(False).alias("is_substitution"),
        etype.str.contains("(?i)jumpball").fill_null(False).alias("is_jump_ball"),
        etype.str.contains("Timeout").fill_null(False).alias("is_timeout"),
    )
    return _pandas_ids(out) if return_as_pandas else out


#: The shot-chart columns :func:`ncaa_pbp_shot_locations` adds, in order.
_SHOT_ADDED = ("shot_x", "shot_y", "shot_distance", "shot_zone", "shot_match")
_SHOT_PBP = ("contest_id", "period", "clock", "shot_value", "event_result", "player_1_id")
_SHOT_SHOTS = (
    "contest_id",
    "period",
    "sec_left",
    "made",
    "point_value",
    "shooter_player_id",
    "shot_x",
    "shot_y",
    "dist_ft",
    "shot_zone",
)


def _nth_pairs(left: pl.DataFrame, right: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    """(_r, _s): the n-th left row of each key paired with the n-th right row, both in their own order."""
    # the key dtypes are pinned on both sides in _shot_keys
    nth = pl.int_range(pl.len()).over(keys).alias("_n")
    return (
        left.sort("_r")
        .with_columns(nth)
        .join(right.sort("_s").with_columns(nth), on=[*keys, "_n"], how="inner")
        .select("_r", "_s")
    )


def _shot_keys(pbp: pl.DataFrame, shots: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The pbp's field goals (``_r``) and the chart's shots (``_s``) on one set of key names and dtypes."""
    clock = pl.col("clock").str.split(":")
    fg = (
        pbp.with_row_index("_r")
        .filter(pl.col("shot_value").is_in([2, 3]) & pl.col("event_result").is_in(["made", "missed"]))
        .select(
            "_r",
            pl.col("contest_id").cast(pl.Utf8),
            pl.col("period").cast(pl.Int64),
            (
                clock.list.get(0, null_on_oob=True).cast(pl.Int64, strict=False) * 60
                + clock.list.get(1, null_on_oob=True).cast(pl.Float64, strict=False)
            )
            .cast(pl.Float64)
            .alias("sec_left"),
            (pl.col("event_result") == "made").alias("made"),
            pl.col("shot_value").cast(pl.Int64).alias("point_value"),
            pl.col("player_1_id").cast(pl.Utf8).alias("shooter"),
        )
    )
    # 2019-2026 shots carry period / sec_left as an all-null column: pin the dtypes so the keys still join.
    sh = (
        shots.select(
            pl.col("contest_id").cast(pl.Utf8),
            pl.col("period").cast(pl.Int64),
            pl.col("sec_left").cast(pl.Float64),
            pl.col("made").cast(pl.Boolean),
            pl.col("point_value").cast(pl.Int64),
            pl.col("shooter_player_id").cast(pl.Utf8).alias("shooter"),
            pl.col("shot_x").cast(pl.Float64),
            pl.col("shot_y").cast(pl.Float64),
            pl.col("dist_ft").cast(pl.Float64).alias("shot_distance"),
            pl.col("shot_zone").cast(pl.Utf8),
        )
        .sort(
            # game order: timed shots by period and seconds left, tenths included (exact ties keep the release
            # order); untimed ones as given
            ["contest_id", "period", "sec_left"],
            descending=[False, False, True],
            nulls_last=True,
            maintain_order=True,
        )
        # under a minute the chart keeps tenths (53.9) and the pbp clock whole seconds (00:53): key on its floor
        .with_columns(pl.col("sec_left").floor())
        .with_row_index("_s")
    )
    return fg, sh


def ncaa_pbp_shot_locations(
    pbp: pl.DataFrame, shots: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Add the shot chart's location to each field goal of the stats.ncaa.org play-by-play release.

    Each two- or three-point attempt (``shot_value`` 2/3, ``made`` / ``missed``) is paired with one shot of
    the ``ncaa_{mbb,wbb}_shots`` release, in two passes:

    1. **time**: the same contest, period, seconds left (the pbp's period ``clock``), result and point value,
       the n-th such attempt with the n-th such shot. A pair whose two shooter ids disagree is dropped.
    2. **sequence**, for what pass 1 left: the same contest, shooter, result and point value, in game order.
       It is the only pass for the seasons whose shots carry no timing (2019-2026 as released).

    Of the field goals in contests the chart covers: 2027 (timed) pairs 99.9% for both leagues (99.8% by time);
    2019-2026, by sequence alone, 91.8-95.5%. Where both passes could pair a 2027 field goal they pick the same
    shot 99.8-99.9% of the time. Under a minute the chart keeps tenths of a second and the pbp clock whole
    seconds, so the time key is the chart's floor. Free throws, non-shots and unpaired field goals get nulls.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows: whole contests, in the release's row order (game
            order). A contest missing some of its field goals shifts the n-th pairing onto the wrong attempts.
        shots: ``load_ncaa_mbb_shots`` / ``load_ncaa_wbb_shots`` rows: every charted shot of the same contests, since
            a missing one shifts the n-th pairing too. Timed shots are put in game order by period and seconds left;
            untimed ones (2019-2026) have nothing to sort by and are taken in the order given, which in the release
            is game order.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``pbp`` in its own row order with ``shot_x`` / ``shot_y`` (feet, the chart's frame, from the basket),
        ``shot_distance`` (feet, the NBA release's name), ``shot_zone`` and ``shot_match`` (``time`` or
        ``sequence``) appended. A column of the same name is replaced, so the function can run twice.

    Raises:
        ValueError: If a column the function reads is missing from either frame.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_shots, ncaa_pbp_shot_locations
            pbp = ncaa_pbp_shot_locations(load_ncaa_mbb_pbp(2027), load_ncaa_mbb_shots(2027))
            pbp.filter(pl.col("shot_match").is_not_null()).select("event_description", "shot_distance")

    See Also:
        * `hoopR`_ -- the R loaders for the men's release
        * `wehoop`_ -- the R loaders for the women's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    for frame, needed, label in ((pbp, _SHOT_PBP, "pbp"), (shots, _SHOT_SHOTS, "shots")):
        missing = [c for c in needed if c not in frame.columns]
        if missing:
            raise ValueError(f"ncaa_pbp_shot_locations: {label} is missing column(s) {missing}")
    fg, sh = _shot_keys(pbp, shots)
    timed = _nth_pairs(
        fg, sh.filter(pl.col("sec_left").is_not_null()), ["contest_id", "period", "sec_left", "made", "point_value"]
    )
    shooters = timed.join(fg.select("_r", "shooter"), on="_r").join(
        sh.select("_s", pl.col("shooter").alias("_s_shooter")), on="_s"
    )
    timed = shooters.filter((pl.col("shooter") == pl.col("_s_shooter")).fill_null(True)).select("_r", "_s")
    seq = _nth_pairs(
        fg.join(timed, on="_r", how="anti").filter(pl.col("shooter").is_not_null()),
        sh.join(timed, on="_s", how="anti"),
        ["contest_id", "shooter", "made", "point_value"],
    )
    pairs = pl.concat(
        [
            timed.with_columns(pl.lit("time").alias("shot_match")),
            seq.with_columns(pl.lit("sequence").alias("shot_match")),
        ]
    )
    out = (
        pbp.drop([c for c in _SHOT_ADDED if c in pbp.columns])
        .with_row_index("_r")
        .join(pairs, on="_r", how="left")
        .join(sh.select("_s", *_SHOT_ADDED[:4]), on="_s", how="left")
        .sort("_r")
        .drop("_r", "_s")
        .select(pl.exclude(_SHOT_ADDED), *_SHOT_ADDED)
    )
    return _pandas_ids(out) if return_as_pandas else out
