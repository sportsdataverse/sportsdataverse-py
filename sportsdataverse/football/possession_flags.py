"""Possession-level flags for the ESPN football play frames, shared by ``CFBPlayProcess`` and ``NFLPlayProcess``.

Every flag here needs more than one row of the game: the drive before this one, the snap before this one, a
timeout between two snaps, or the drive's other snaps. One definition serves both leagues; where the leagues
differ (garbage time) the league picks the rule.

* ``drive_start_transition``: how the possession began, in nflverse's vocabulary (``KICKOFF``, ``PUNT``,
  ``INTERCEPTION``, ``FUMBLE``, ``DOWNS``, ``MISSED_FG``, ``BLOCKED_FG``, ``BLOCKED_PUNT``, ``MUFFED_PUNT``,
  ``ONSIDE_KICK``, ...), read from the previous ESPN drive's ``drive.result``: a score, the end of a half or a
  defensive / return touchdown is followed by a ``KICKOFF``. ``ONSIDE_KICK`` / ``MUFFED_PUNT`` are read from the
  plays (an onside kickoff, a "muff") and need the same team to keep the ball. A CFB drive ESPN split at the
  quarter break continues the possession before it; an unknown start ("Not provided") is null. It agrees with
  nflverse's on 99.8% of the 2026 NFL drives (3,812 of 3,819 joined).
* ``short_field``: the drive began in the opponent's territory after a turnover (interception, fumble, downs, a
  blocked kick or a muffed punt).
* ``after_timeout``: the first snap after a team timeout (an official timeout is not one).
* ``secs_since_prev_snap``: wall-clock seconds since the drive's previous snap (null on its first, and where
  ESPN's wallclock runs backwards).
* ``two_minute_drill``: the drive began with 2:00 or less left in the 2nd or 4th quarter, and in the 4th the
  offense was not ahead.
* ``hurry_up``: at least half of the drive's snaps were no-huddle (2026: 2.8% of NFL snaps, 58% of CFB ones).
* ``garbage_time``: the margin says the result is settled. CFB: Bill Connelly's rule, the margin above 43 / 37 /
  27 / 21 points in the 1st / 2nd / 3rd / 4th quarter (and overtime). NFL (owner's choice, 2026-12-05): above 28
  in the 3rd quarter, above 21 in the 4th or overtime, or above 16 in the last 5:00; 4.5% of 2026 nflverse
  run / pass plays.

Every flag is ``Int8`` 0/1 (``drive_start_transition`` is a string, ``secs_since_prev_snap`` a float), and every
lag is taken within the game, so a frame of many games never leaks one game into the next.
"""

from __future__ import annotations

from typing import Literal

import polars as pl

__all__ = ["add_possession_flags"]

#: Drive results after which the next possession starts with a kick: a score or the end of a period. A defensive
#: or return touchdown ("INT TD") is one too, and its next drive belongs to the team that lost the ball.
_KICK_AFTER = ("TD", "FG", "SF", "END OF HALF", "END OF GAME", "FUMBLE, SF")
#: Drive starts that are a turnover, for ``short_field``.
_TURNOVER_STARTS = ("INTERCEPTION", "FUMBLE", "DOWNS", "BLOCKED_FG", "BLOCKED_PUNT", "MUFFED_PUNT")
#: Connelly's CFB garbage-time margins by quarter (the 4th applies to overtime too): a copy of
#: ``cfb_advanced_constants.GARBAGE_TIME_MARGIN`` (importing it here would load the CFB package from the NFL path,
#: a cycle); a test holds the two equal.
_CFB_GARBAGE = {1: 43, 2: 37, 3: 27, 4: 21}

_GAME = "game_id"
_ORDER = "game_play_number"
_DRIVE = "drive.id"
_DRIVE_COLS = ("drive_start_transition", "short_field", "two_minute_drill", "hurry_up")
#: Inputs an older feed may lack (2004-05 CFB has no wallclock): a missing one reads as null, so its flag is 0 / null.
_OPTIONAL: dict[str, type[pl.DataType]] = {
    "wallclock": pl.String,
    "kickoff_onside": pl.Boolean,
    "no_huddle": pl.Int64,
    "homeTimeoutCalled": pl.Boolean,
    "awayTimeoutCalled": pl.Boolean,
    "text": pl.String,
}


def _drive_table(df: pl.DataFrame) -> pl.DataFrame:
    """One row per ESPN drive, in game order: its first snap's state, its result and the previous drive's.

    ESPN also makes drives without a snap: a kickoff alone (CFB credits it to the kicking team) or a fumbled
    kickoff return. They stay in the sequence, since their result is how the next possession began, so the team
    order alone cannot say "onside kick" or "muffed punt": both are read from the plays, an onside kickoff after
    the previous real drive's last snap, a muff on or after it.
    """
    scrimmage = (pl.col("scrimmage_play") == True).fill_null(False)
    onside = (pl.col("kickoff_onside") == True).fill_null(False)
    muff = pl.col("text").fill_null("").str.contains(r"(?i)\bmuff")
    drives = (
        df.filter(pl.col(_DRIVE).is_not_null())
        .sort([_GAME, _ORDER])
        .with_columns(
            _onsides=onside.cast(pl.Int32).cum_sum().over(_GAME),
            _muffs=muff.cast(pl.Int32).cum_sum().over(_GAME),
            _muff=muff.cast(pl.Int32),
        )
        .group_by([_GAME, _DRIVE], maintain_order=True)
        .agg(
            *(
                pl.col(c).filter(scrimmage).first().alias(a)
                for c, a in (
                    ("period", "_period"),
                    ("start.TimeSecsRem", "_secs"),
                    ("pos_score_diff_start", "_margin"),
                    ("start.yardsToEndzone", "_yte"),
                )
            ),
            _first=pl.col(_ORDER).min(),
            _team=pl.col("drive.team.abbreviation").first(),
            _result=pl.col("drive.result").first().str.to_uppercase(),
            _half=pl.col("half").first(),
            # the counts at the drive's first snap (or, with no snap, its last play) and before its last snap
            _onsides_in=pl.coalesce(pl.col("_onsides").filter(scrimmage).first(), pl.col("_onsides").last()),
            _muffs_in=pl.coalesce(pl.col("_muffs").filter(scrimmage).first(), pl.col("_muffs").last()),
            _onsides_out=pl.col("_onsides").filter(scrimmage).last(),
            _muffs_out=(pl.col("_muffs") - pl.col("_muff")).filter(scrimmage).last(),
            _snaps=scrimmage.sum(),
            _no_huddle=(scrimmage & (pl.col("no_huddle") == 1)).sum(),
        )
        .sort([_GAME, "_first"])
        .with_columns(
            *(pl.col(c).shift(1).over(_GAME).alias(f"_prev{c}") for c in ("_result", "_team", "_half")),
            # since the last drive that had a snap
            *(
                pl.col(c).shift(1).forward_fill().over(_GAME).fill_null(0).alias(f"_prev{c}")
                for c in ("_onsides_out", "_muffs_out")
            ),
        )
    )
    prev, same = pl.col("_prev_result"), pl.col("_prev_team") == pl.col("_team")
    onside_kick = same & (pl.col("_onsides_in") > pl.col("_prev_onsides_out"))
    muffed_punt = same & (pl.col("_muffs_in") > pl.col("_prev_muffs_out"))
    transition = (
        pl.when(prev.is_null() | (pl.col("_prev_half") != pl.col("_half")))
        .then(pl.lit("KICKOFF"))
        # ESPN's CFB feed splits a drive at the quarter break: the same possession continues
        .when(prev.is_in(["END OF QUARTER", "NOT PROVIDED"]))
        .then(pl.lit(None, pl.String))
        .when(onside_kick)
        .then(pl.lit("ONSIDE_KICK"))
        .when(prev.is_in(_KICK_AFTER) | prev.str.ends_with(" TD"))
        .then(pl.lit("KICKOFF"))
        .when(prev == "PUNT")
        .then(pl.when(muffed_punt).then(pl.lit("MUFFED_PUNT")).otherwise(pl.lit("PUNT")))
        .when(prev == "INT")
        .then(pl.lit("INTERCEPTION"))
        .otherwise(prev.str.replace_all(" ", "_"))
    )
    continued = (prev == "END OF QUARTER") & same
    return (
        drives.with_columns(drive_start_transition=transition)
        .with_columns(
            pl.when(continued)
            .then(pl.col("drive_start_transition").forward_fill().over(_GAME))
            .otherwise(pl.col("drive_start_transition"))
            .alias("drive_start_transition")
        )
        .with_columns(
            short_field=(pl.col("drive_start_transition").is_in(_TURNOVER_STARTS) & (pl.col("_yte") < 50))
            .fill_null(False)
            .cast(pl.Int8),
            two_minute_drill=(
                (pl.col("_period").is_in([2, 4]) & (pl.col("_secs") <= 120))
                & ((pl.col("_period") == 2) | (pl.col("_margin") <= 0))
            )
            .fill_null(False)
            .cast(pl.Int8),
            hurry_up=((pl.col("_snaps") > 0) & (2 * pl.col("_no_huddle") >= pl.col("_snaps"))).cast(pl.Int8),
        )
    )


def _garbage_time(league: Literal["cfb", "nfl"]) -> pl.Expr:
    """The margin-based garbage-time rule of ``league``, on a play's start-of-play state."""
    q, margin = pl.col("period"), pl.col("pos_score_diff_start").abs()
    if league == "cfb":
        rule = pl.lit(False)
        for quarter, above in _CFB_GARBAGE.items():
            in_quarter = (q >= quarter) if quarter == 4 else (q == quarter)
            rule = rule | (in_quarter & (margin > above))
    else:
        last_five = (q >= 4) & (pl.col("start.TimeSecsRem") <= 300)
        rule = ((q == 3) & (margin > 28)) | ((q >= 4) & (margin > 21)) | (last_five & (margin > 16))
    return rule.fill_null(False).cast(pl.Int8).alias("garbage_time")


def _snap_cols() -> list[pl.Expr]:
    """``after_timeout`` and ``secs_since_prev_snap`` (needs the frame sorted by game and play order)."""
    scrimmage = (pl.col("scrimmage_play") == True).fill_null(False)
    timeouts = ((pl.col("homeTimeoutCalled") == True) | (pl.col("awayTimeoutCalled") == True)).fill_null(False)
    called = timeouts.cast(pl.Int32).cum_sum().over(_GAME)
    # the timeouts called before the previous snap: carried forward from each snap to the next
    before_prev = pl.when(scrimmage).then(called).shift(1).forward_fill().over(_GAME).fill_null(0)
    clock = pl.col("wallclock").str.to_datetime("%Y-%m-%dT%H:%M:%SZ", strict=False)
    prev_clock = pl.when(scrimmage).then(clock).shift(1).forward_fill().over([_GAME, _DRIVE])
    return [
        (scrimmage & (called > before_prev)).cast(pl.Int8).alias("after_timeout"),
        # ESPN's wallclock sometimes runs backwards (CFB 2026: 455 snaps): no elapsed time is known there
        pl.when(scrimmage & (clock >= prev_clock))
        .then((clock - prev_clock).dt.total_seconds().cast(pl.Float64))
        .alias("secs_since_prev_snap"),
    ]


def add_possession_flags(df: pl.DataFrame, *, league: Literal["cfb", "nfl"]) -> pl.DataFrame:
    """Add the possession-level flags to an ESPN football play frame (one game or many).

    Args:
        df: ``CFBPlayProcess`` / ``NFLPlayProcess`` play frame, with ``game_id``, ``game_play_number``,
            ``drive.id``, ``drive.result``, ``drive.team.abbreviation``, ``half``, ``period``,
            ``start.TimeSecsRem``, ``pos_score_diff_start``, ``start.yardsToEndzone``, ``scrimmage_play``,
            ``no_huddle``, ``kickoff_onside``, ``text``, ``homeTimeoutCalled`` / ``awayTimeoutCalled`` and
            ``wallclock``.
        league: ``"cfb"`` or ``"nfl"``: which garbage-time rule applies.

    Returns:
        ``df`` in its own row order, with ``drive_start_transition``, ``short_field``, ``two_minute_drill``,
        ``hurry_up``, ``after_timeout``, ``secs_since_prev_snap`` and ``garbage_time`` (see the module docstring).

    Raises:
        ValueError: If ``league`` is not ``"cfb"`` or ``"nfl"``.

    Example:
        On a processed game::

            from sportsdataverse.nfl import NFLPlayProcess
            from sportsdataverse.football.possession_flags import add_possession_flags
            proc = NFLPlayProcess(gameId=401671740)
            proc.espn_nfl_pbp()
            proc.run_processing_pipeline()
            plays = add_possession_flags(proc.plays_frame, league="nfl")
    """
    if league not in ("cfb", "nfl"):
        raise ValueError(f"league must be 'cfb' or 'nfl', not {league!r}")
    if df.is_empty():
        return df.with_columns(
            pl.lit(None, pl.String).alias("drive_start_transition"),
            *(pl.lit(None, pl.Int8).alias(c) for c in _DRIVE_COLS[1:]),
            pl.lit(None, pl.Int8).alias("after_timeout"),
            pl.lit(None, pl.Float64).alias("secs_since_prev_snap"),
            pl.lit(None, pl.Int8).alias("garbage_time"),
        )
    missing = [c for c in _OPTIONAL if c not in df.columns]
    work = df.with_columns(pl.lit(None, _OPTIONAL[c]).alias(c) for c in missing)
    drives = _drive_table(work).select(_GAME, _DRIVE, *_DRIVE_COLS)
    return (
        work.with_row_index("_row")
        .sort([_GAME, _ORDER])
        .with_columns(*_snap_cols(), _garbage_time(league))
        .join(drives, on=[_GAME, _DRIVE], how="left")
        .sort("_row")
        .drop("_row", *missing)
    )
