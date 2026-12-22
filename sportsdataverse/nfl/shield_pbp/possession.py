"""The shared football flags (P3) on the Shield (``model_pbp``) play-by-play, through an nflverse-to-ESPN adapter.

``football.possession_flags`` and ``football.play_flags`` read the ESPN processors' column names. This module
reads the Shield build's nflverse columns into a separate, narrow frame under those names, runs both, and appends
their outputs: ``short_field``, ``after_timeout``, ``secs_since_prev_snap``, ``two_minute_drill``, ``hurry_up``,
``garbage_time``, ``success_yards``, ``explosive_yards``, ``fake_punt`` and ``fake_fg`` (definitions in those two
modules). It runs inside ``build_pbp`` before the TIMEOUT rows are dropped, since ``after_timeout`` needs them.

The mapping, where it is not a rename:

- a drive is nflverse's ``fixed_drive``; a team timeout is a TIMEOUT row with ``timeout_team`` (an official
  "Timeout at 08:14." has none); a snap is a run, pass or spike ``play_type``, not a kneel-down or a two-point try,
  as the ESPN processor's ``scrimmage_play``.
- ``hurry_up`` is null on a game whose text tags no no-huddle snap: Shield tags it stadium by stadium (2003: 21 of 32
  home teams never; 2015: 1), so such a game is unknown, not 0.
- ``drive.result``, ``drive.team.abbreviation``, ``half`` and ``kickoff_onside`` feed only the shared
  ``drive_start_transition``, which is not kept.
- a scramble is a run (``rush_attempt``), as ESPN has it; nflverse's ``pass`` counts it as a dropback.
- ``wallclock`` is ``time_of_day`` without its milliseconds, given a date where it has none (through 2002).
- ``short_field`` reads nflverse's own ``drive_start_transition`` (the Shield build already has it): a turnover
  start whose first snap is in the opponent's territory. The shared module's ``drive_start_transition`` is not kept.

On the 2024 BAL-KC, 2025 CAR-JAX and 2015 DET-SD games, joined by play text to the ESPN processor's flags,
agreement is 95-100% per flag; the rest are the feeds' different drive splits and timeout rows.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.football.play_flags import _col, add_play_flags
from sportsdataverse.football.possession_flags import _TURNOVER_STARTS, add_possession_flags

_POSSESSION = ("short_field", "after_timeout", "secs_since_prev_snap", "two_minute_drill", "hurry_up", "garbage_time")
_PLAY = ("success_yards", "explosive_yards", "fake_punt", "fake_fg")
_OUTPUTS = (*_POSSESSION, *_PLAY)
#: A snap, as the ESPN processor's scrimmage_play: a run, pass or spike (a kneel-down and a two-point try are not).
_SNAPS = ("run", "pass", "qb_spike")


def _one(df: pl.DataFrame, col: str) -> pl.Expr:
    return (pl.col(col) == 1).fill_null(False) if col in df.columns else pl.lit(False)


def _or_null(df: pl.DataFrame, col: str, dtype: type[pl.DataType]) -> pl.Expr:
    return _col(df, col, dtype).alias(col)


def _espn_inputs(df: pl.DataFrame) -> pl.DataFrame:
    """The shared modules' ESPN-named inputs, read off the Shield nflverse-shape frame."""
    team_to = _one(df, "timeout") & _or_null(df, "timeout_team", pl.String).is_not_null()
    play_type = _or_null(df, "play_type", pl.String)
    desc = _or_null(df, "desc", pl.String)
    sack = _one(df, "sack")
    # a two-point try has no down: not a snap and not a play the flags score (ESPN leaves it out too)
    try_ = _one(df, "two_point_attempt")
    rush = _one(df, "rush_attempt") & ~try_
    return df.select(
        "game_id",
        _or_null(df, "season", pl.Int64),
        pl.int_range(pl.len()).over("game_id").alias("game_play_number"),
        _or_null(df, "fixed_drive", pl.Int64).cast(pl.String).alias("drive.id"),
        _or_null(df, "fixed_drive_result", pl.String).str.to_uppercase().alias("drive.result"),
        _or_null(df, "posteam", pl.String).alias("drive.team.abbreviation"),
        _or_null(df, "game_half", pl.String)
        .replace_strict({"Half1": 1, "Half2": 2, "Overtime": 3}, default=None, return_dtype=pl.Int64)
        .alias("half"),
        _or_null(df, "qtr", pl.Int64).alias("period"),
        _or_null(df, "half_seconds_remaining", pl.Int64).alias("start.TimeSecsRem"),
        _or_null(df, "score_differential", pl.Int64).alias("pos_score_diff_start"),
        _or_null(df, "yardline_100", pl.Int64).alias("start.yardsToEndzone"),
        _or_null(df, "down", pl.Int64).alias("start.down"),
        _or_null(df, "ydstogo", pl.Int64).alias("start.distance"),
        (play_type.is_in(_SNAPS).fill_null(False) & ~try_).alias("scrimmage_play"),
        _one(df, "kickoff_attempt").alias("kickoff_play"),
        (_one(df, "kickoff_attempt") & desc.str.contains("(?i)onside").fill_null(False)).alias("kickoff_onside"),
        _one(df, "punt_attempt").alias("punt"),
        _one(df, "field_goal_attempt").alias("fg_attempt"),
        _or_null(df, "no_huddle", pl.Int64).alias("no_huddle"),
        pl.when(team_to).then(pl.lit("Timeout")).otherwise(play_type).alias("type.text"),
        desc.alias("text"),
        (team_to & (pl.col("timeout_team") == pl.col("home_team"))).fill_null(False).alias("homeTimeoutCalled")
        if {"timeout_team", "home_team"} <= set(df.columns)
        else pl.lit(False).alias("homeTimeoutCalled"),
        (team_to & (pl.col("timeout_team") == pl.col("away_team"))).fill_null(False).alias("awayTimeoutCalled")
        if {"timeout_team", "away_team"} <= set(df.columns)
        else pl.lit(False).alias("awayTimeoutCalled"),
        # Shield's time_of_day carries milliseconds ("2026-09-13T20:25:43.600Z"); the shared reader takes whole seconds.
        # Through 2002 it is a bare "16:05:18": any date does, since only gaps are read and one past midnight is dropped
        _or_null(df, "time_of_day", pl.String)
        .str.replace(r"\.\d+Z$", "Z")
        .str.replace(r"^(\d{2}:\d{2}:\d{2})$", "2000-01-01T${1}Z")
        .alias("wallclock"),
        # nflverse marks a scramble pass 1 / rush 0 (a dropback); the shared flags read it as a run, as ESPN does
        rush.alias("rush"),
        (_one(df, "pass_attempt") & ~_one(df, "rush_attempt") & ~try_).alias("pass"),
        sack.alias("sack"),
        _or_null(df, "rushing_yards", pl.Int64).cast(pl.Int64, strict=False).alias("yds_rushed"),
        _or_null(df, "receiving_yards", pl.Int64).cast(pl.Int64, strict=False).alias("yds_receiving"),
        pl.when(sack).then(_or_null(df, "yards_gained", pl.Int64)).cast(pl.Int64, strict=False).alias("yds_sacked"),
        (_one(df, "interception") | _one(df, "fumble_lost")).alias("turnover_vec"),
        _one(df, "touchdown").alias("touchdown"),
        (play_type == "no_play").fill_null(False).alias("penalty_no_play"),
        _one(df, "qb_kneel").alias("kneel_down"),
        _one(df, "qb_spike").alias("qb_spike"),
    )


def add_shield_possession_flags(df: pl.DataFrame) -> pl.DataFrame:
    """Append the shared possession and per-play flags (module docstring) to a Shield nflverse-shape frame.

    Args:
        df (pl.DataFrame): The Shield build frame, TIMEOUT rows included, in play order within each game, with
            ``game_id`` and (read when present) the nflverse columns the module docstring names. A recompute
            replaces earlier flags.

    Returns:
        pl.DataFrame: ``df`` with the ten flag columns appended, or replaced in place (Int8,
        ``secs_since_prev_snap`` Float64), rows and order unchanged.

    Example:
        On a Shield game (``build_pbp`` already calls it, before dropping the TIMEOUT rows)::

            import gzip, json
            from sportsdataverse.nfl.shield_pbp.build import build_pbp
            plays = build_pbp(json.loads(gzip.decompress(open("2024_01_BAL_KC.json.gz", "rb").read())))
            plays.select("after_timeout", "success_yards", "hurry_up").describe()

    See Also:
        * `nflfastR`_ -- the nflverse columns the adapter reads

    .. _nflfastR: https://www.nflfastr.com
    """
    # with_columns replaces a flag already there in place, so a recompute keeps the column order
    if df.is_empty():
        return df.with_columns(
            pl.lit(None, pl.Float64 if c == "secs_since_prev_snap" else pl.Int8).alias(c) for c in _OUTPUTS
        )
    work = add_play_flags(add_possession_flags(_espn_inputs(df), league="nfl"))
    snap_yardline = pl.col("yardline_100").filter(pl.col("play_type").is_in(_SNAPS)).first()
    short = (
        (
            pl.col("drive_start_transition").is_in(_TURNOVER_STARTS).fill_null(False)
            & (snap_yardline.over(["game_id", "fixed_drive"]) < 50).fill_null(False)
        )
        .cast(pl.Int8)
        .alias("short_field")
        if {"drive_start_transition", "yardline_100", "play_type", "fixed_drive"} <= set(df.columns)
        else pl.lit(None, pl.Int8).alias("short_field")
    )
    return df.with_columns(short, *(work.get_column(c) for c in _OUTPUTS[1:]))
