"""Possession-level flags for the ESPN football play frames, shared by ``CFBPlayProcess`` and ``NFLPlayProcess``.

Every flag here needs more than one row of the game: the drive before this one, the snap before this one, a
timeout between two snaps, or the drive's other snaps. One definition serves both leagues; where the leagues
differ (garbage time, college overtime, the hurry-up feed) the league picks the rule.

* ``drive_start_transition``: how the possession began, in nflverse's vocabulary (``KICKOFF``, ``PUNT``,
  ``INTERCEPTION``, ``FUMBLE``, ``DOWNS``, ``MISSED_FG``, ``BLOCKED_FG``, ``BLOCKED_PUNT``, ``MUFFED_PUNT``,
  ``ONSIDE_KICK``), read from the previous ESPN drive's ``drive.result`` (its older spellings, "INTERCEPTED PASS",
  "FG GOOD", "POSS. ON DOWNS", mapped first): a score, the end of a half, entering overtime or a defensive / return
  touchdown is followed by a ``KICKOFF``. ``ONSIDE_KICK``, ``MUFFED_PUNT`` and a return ``FUMBLE`` are read from the
  plays (an onside kickoff; a "muff"; a fumble on the punt / interception return, or on the kickoff after a score)
  and need the same team to keep the ball. A CFB drive ESPN split at the quarter break continues the possession
  before it; a college overtime possession and anything outside the vocabulary are null. Agreement with nflverse's
  by NFL drive: 2006 98.1%, 2010 98.5%, 2013 98.8%, 2015 99.8%, 2021 99.9%, 2026 100%. Known limits: nflverse's
  ``MUFFED_KICKOFF`` / ``OWN_KICKOFF`` are not told apart (they read ``KICKOFF``); NFL 2006-07 text is a type label,
  so its onside / muff / fumble starts cannot be read; CFB text names a muff only from 2025 (earlier muffs read as a
  ``FUMBLE`` after the punt).
* ``short_field``: the drive began in the opponent's territory after a turnover (interception, fumble, downs, a
  blocked kick or a muffed punt).
* ``after_timeout``: the first snap after a team timeout, with no down or kick between. A team timeout is ESPN's
  team flag or a "Timeout" row that is not an official one or the two-minute warning (2005-08 NFL flags few or none);
  college's two-minute timeout (2024 on, at 2:00 of the 2nd / 4th quarter) is not one.
* ``secs_since_prev_snap``: wall-clock seconds since the drive's previous snap. Null on its first, where the gap is
  0 s, negative or over 15 minutes, right after a 0 s gap, in a game whose wallclock is mostly frozen (CFB 2014-24
  often records an update time, not the snap's), and where the feed has no wallclock (NFL and CFB before 2014).
* ``two_minute_drill``: the drive began with 2:00 or less left in the 2nd or 4th quarter, and in the 4th the
  offense was not ahead.
* ``hurry_up``: at least half of the drive's snaps were no-huddle (2026: 2.8% of NFL snaps, 60% of CFB ones). Null
  where the feed records no no-huddle: a CFB game with none (the feed is partial game by game before 2025), an NFL
  season with none (before 2008; later, an NFL game without one simply had none).
* ``garbage_time``: the margin says the result is settled. CFB: Bill Connelly's rule, the margin above 43 / 37 /
  27 / 21 points in the 1st / 2nd / 3rd / 4th quarter (and overtime). NFL (owner's choice, 2026-12-05): above 28
  in the 3rd quarter, above 21 in the 4th or overtime, or above 16 in the last 5:00; 4.5% of 2026 nflverse
  run / pass plays.

Every flag is ``Int8`` 0/1 in the processors (``load_cfb_pbp`` returns the release's Int64), ``drive_start_transition``
a string and ``secs_since_prev_snap`` a float; every lag is taken within the game, so a frame of many games never
leaks one game into the next.
"""

from __future__ import annotations

from typing import Literal

import polars as pl

__all__ = ["add_possession_flags"]

#: ESPN's older drive-result spellings, mapped to the current ones before they are read (NFL 2006-13, CFB 2004-13).
_RESULT_ALIASES = {
    "INTERCEPTED PASS": "INT",
    "PASS INT": "INT",
    "INTERCEPTION": "INT",
    "FUMBLE RECOVERY (OPPONENT)": "FUMBLE",
    "FG GOOD": "FG",
    "MADE FG": "FG",
    "FIELD GOAL": "FG",
    "FG MISSED": "MISSED FG",
    "POSS. ON DOWNS": "DOWNS",
    "TURNOVER ON DOWNS": "DOWNS",
    "KICKOFF (TD)": "KICKOFF TD",
    "INT RETURN TOUCH": "INT TD",
    "END OF 2ND QUARTER": "END OF HALF",
    "END OF 4TH QUARTER": "END OF GAME",
    "END OF 1ST QUARTER": "END OF QUARTER",
    "END OF 3RD QUARTER": "END OF QUARTER",
}
#: Drive results after which the next possession starts with a kick: a score or the end of a period. A defensive
#: or return touchdown ("INT TD") is one too, and its next drive belongs to the team that lost the ball.
_KICK_AFTER = ("TD", "FG", "SF", "END OF HALF", "END OF GAME", "FUMBLE, SF")
#: The only values published: nflverse's vocabulary. Anything else ESPN writes ("RUSH", "PENALTY") is null.
_TRANSITIONS = (
    "KICKOFF",
    "PUNT",
    "INTERCEPTION",
    "FUMBLE",
    "DOWNS",
    "MISSED_FG",
    "BLOCKED_FG",
    "BLOCKED_PUNT",
    "MUFFED_PUNT",
    "ONSIDE_KICK",
    "BLOCKED_FG,_DOWNS",
    "BLOCKED_PUNT,_DOWNS",
)
#: Drive starts that are a turnover, for ``short_field``.
_TURNOVER_STARTS = ("INTERCEPTION", "FUMBLE", "DOWNS", "BLOCKED_FG", "BLOCKED_PUNT", "MUFFED_PUNT")
#: Connelly's CFB garbage-time margins by quarter (the 4th applies to overtime too): a copy of
#: ``cfb_advanced_constants.GARBAGE_TIME_MARGIN`` (importing it here would load the CFB package from the NFL path,
#: a cycle); a test holds the two equal.
_CFB_GARBAGE = {1: 43, 2: 37, 3: 27, 4: 21}
#: A snap gap longer than this is a stale wallclock (a placeholder followed by the next day), not tempo.
_MAX_SNAP_GAP = 900
#: A game where more than this share of snap gaps is exactly 0 s has a frozen wallclock (CFB 2014-24 often does).
_FROZEN_CLOCK_SHARE = 0.25

_GAME = "game_id"
_ORDER = "game_play_number"
_DRIVE = "drive.id"
_ROW = "__possession_row"
_DRIVE_COLS = ("drive_start_transition", "short_field", "two_minute_drill", "hurry_up")
_OUTPUTS = (*_DRIVE_COLS, "after_timeout", "secs_since_prev_snap", "garbage_time")
#: Inputs an older feed may lack (NFL and CFB before 2014 have no wallclock): a missing one reads as null.
_OPTIONAL: dict[str, type[pl.DataType]] = {
    "wallclock": pl.String,
    "kickoff_onside": pl.Boolean,
    "kickoff_play": pl.Boolean,
    "punt": pl.Boolean,
    "fg_attempt": pl.Boolean,
    "no_huddle": pl.Int64,
    "homeTimeoutCalled": pl.Boolean,
    "awayTimeoutCalled": pl.Boolean,
    "type.text": pl.String,
    "season": pl.Int64,
    "text": pl.String,
}


def _retypable(df: pl.DataFrame, col: str) -> bool:
    """Whether ``col`` reads as its ``_OPTIONAL`` dtype without loss: all null, or an integer / boolean as another."""
    have, want = df.schema[col], _OPTIONAL[col]
    # an integer or boolean source only: a cast truncates a float
    numeric = (have.is_integer() or have == pl.Boolean) and (want.is_numeric() or want == pl.Boolean)
    return df.get_column(col).null_count() == df.height or numeric


def _drive_table(df: pl.DataFrame, league: Literal["cfb", "nfl"]) -> pl.DataFrame:
    """One row per ESPN drive, in game order: its first snap's state, its result and the previous drive's.

    ESPN also makes drives without a snap: a kickoff alone (CFB credits it to the kicking team) or a fumbled
    kickoff return. They stay in the sequence, since their result is how the next possession began, so the team
    order alone cannot say "onside kick", "muffed punt" or "fumble": each is read from the plays, an onside kickoff
    after the previous real drive's last snap, a muff or a (return) fumble on or after it.
    """
    scrimmage = (pl.col("scrimmage_play") == True).fill_null(False)
    text = pl.col("text").fill_null("")
    onside = (pl.col("kickoff_onside") == True).fill_null(False)
    muff = text.str.contains(r"(?i)\bmuff")
    fumble = text.str.contains(r"(?i)\bfumble") & ~muff
    # after a score the ball is kicked: only a fumble on the kickoff hands the same team the ball again
    kick_fumble = fumble & (pl.col("kickoff_play") == True).fill_null(False)
    result = pl.col("drive.result").str.to_uppercase()
    drives = (
        df.filter(pl.col(_DRIVE).is_not_null())
        .sort([_GAME, _ORDER])
        .with_columns(
            *(
                e.cast(pl.Int32).cum_sum().over(_GAME).alias(f"_{n}s")
                for n, e in (("onside", onside), ("muff", muff), ("fumble", fumble), ("kick_fumble", kick_fumble))
            ),
            _muff=muff.cast(pl.Int32),
            _fumble=fumble.cast(pl.Int32),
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
            # the counts at the drive's first snap (or, with no snap, its last play) and before its last snap
            *(
                pl.coalesce(pl.col(f"_{n}s").filter(scrimmage).first(), pl.col(f"_{n}s").last()).alias(f"_{n}s_in")
                for n in ("onside", "muff", "fumble", "kick_fumble")
            ),
            _onsides_out=pl.col("_onsides").filter(scrimmage).last(),
            _kick_fumbles_out=pl.col("_kick_fumbles").filter(scrimmage).last(),
            _muffs_out=(pl.col("_muffs") - pl.col("_muff")).filter(scrimmage).last(),
            _fumbles_out=(pl.col("_fumbles") - pl.col("_fumble")).filter(scrimmage).last(),
            # ordered by the first snap: a stray row (a timeout filed under the next drive) would move it earlier
            _first=pl.coalesce(pl.col(_ORDER).filter(scrimmage).min(), pl.col(_ORDER).min()),
            _team=pl.col("drive.team.abbreviation").first(),
            _result=result.first().replace(_RESULT_ALIASES),
            _half=pl.col("half").first(),
            _season=pl.col("season").first(),
            _snaps=scrimmage.sum(),
            _no_huddle=(scrimmage & (pl.col("no_huddle") == 1)).sum(),
        )
        .sort([_GAME, "_first"])
        .with_columns(
            *(pl.col(c).shift(1).over(_GAME).alias(f"_prev{c}") for c in ("_result", "_team", "_half")),
            # since the last drive that had a snap
            *(
                pl.col(c).shift(1).forward_fill().over(_GAME).fill_null(0).alias(f"_prev{c}")
                for c in ("_onsides_out", "_muffs_out", "_fumbles_out", "_kick_fumbles_out")
            ),
            # the previous real drive's period: entering overtime is a kickoff, as a new half is
            _prev_period=pl.col("_period").shift(1).forward_fill().over(_GAME),
            # a feed that records no no-huddle snap cannot say hurry-up: CFB's is partial game by game before 2025;
            # the NFL's runs from 2008, so an NFL game without one simply had none (judged by season)
            _no_huddle_known=pl.col("_no_huddle").sum().over(_GAME if league == "cfb" else "_season") > 0,
        )
    )
    prev, same = pl.col("_prev_result"), pl.col("_prev_team") == pl.col("_team")
    transition = _transition()
    # a college overtime possession starts at the 25 with no kick: it has no transition and no short field
    college_ot = (pl.col("_period") >= 5) if league == "cfb" else pl.lit(False)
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
            pl.when(pl.col("drive_start_transition").is_in(_TRANSITIONS) & ~college_ot.fill_null(False))
            .then(pl.col("drive_start_transition"))
            .alias("drive_start_transition")
        )
        .with_columns(**_drive_flags())
    )


def _drive_flags() -> dict[str, pl.Expr]:
    """``short_field``, ``two_minute_drill`` and ``hurry_up`` from a :func:`_drive_table` row."""
    return {
        "short_field": (pl.col("drive_start_transition").is_in(_TURNOVER_STARTS) & (pl.col("_yte") < 50))
        .fill_null(False)
        .cast(pl.Int8),
        "two_minute_drill": (
            (pl.col("_period").is_in([2, 4]) & (pl.col("_secs") <= 120))
            & ((pl.col("_period") == 2) | (pl.col("_margin") <= 0))
        )
        .fill_null(False)
        .cast(pl.Int8),
        "hurry_up": pl.when(pl.col("_no_huddle_known")).then(
            ((pl.col("_snaps") > 0) & (2 * pl.col("_no_huddle") >= pl.col("_snaps"))).cast(pl.Int8)
        ),
    }


def _transition() -> pl.Expr:
    """A drive's ``drive_start_transition`` from its row of :func:`_drive_table` (before the vocabulary filter)."""
    prev, same = pl.col("_prev_result"), pl.col("_prev_team") == pl.col("_team")
    onside_kick = same & (pl.col("_onsides_in") > pl.col("_prev_onsides_out"))
    muffed_punt = same & (pl.col("_muffs_in") > pl.col("_prev_muffs_out"))
    # the same team keeps the ball after a punt or interception because the return was fumbled back; after a score,
    # because the kickoff return was (a fumble the offense recovered itself before scoring is not one)
    return_fumble = same & (pl.col("_fumbles_in") > pl.col("_prev_fumbles_out"))
    kick_return_fumble = same & (pl.col("_kick_fumbles_in") > pl.col("_prev_kick_fumbles_out"))
    new_period = (pl.col("_prev_half") != pl.col("_half")) | ((pl.col("_period") >= 5) & (pl.col("_prev_period") < 5))
    return (
        pl.when(prev.is_null() | new_period.fill_null(False))
        .then(pl.lit("KICKOFF"))
        # ESPN's CFB feed splits a drive at the quarter break: the same possession continues
        .when(prev.is_in(["END OF QUARTER", "NOT PROVIDED"]))
        .then(pl.lit(None, pl.String))
        .when(onside_kick)
        .then(pl.lit("ONSIDE_KICK"))
        .when(muffed_punt & (prev == "PUNT"))
        .then(pl.lit("MUFFED_PUNT"))
        .when((return_fumble & prev.is_in(["PUNT", "INT"])) | (kick_return_fumble & prev.is_in(["TD", "FG", "SF"])))
        .then(pl.lit("FUMBLE"))
        .when(prev.is_in(_KICK_AFTER) | prev.str.ends_with(" TD"))
        .then(pl.lit("KICKOFF"))
        .when(prev == "INT")
        .then(pl.lit("INTERCEPTION"))
        .otherwise(prev.str.replace_all(" ", "_"))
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


def _snap_cols(league: Literal["cfb", "nfl"]) -> list[pl.Expr]:
    """``after_timeout`` and ``secs_since_prev_snap`` (needs the frame sorted by game and play order)."""
    scrimmage = (pl.col("scrimmage_play") == True).fill_null(False)
    # any down or kick ends the stretch a timeout belongs to (a punt or field goal between a timeout and the next
    # team's first snap is not "after the timeout")
    action = (
        scrimmage | (pl.col("kickoff_play") == True) | (pl.col("punt") == True) | (pl.col("fg_attempt") == True)
    ).fill_null(False)
    # a team timeout: ESPN's flags, or (2005-07 NFL, which sets no flag) a "Timeout" row that is not an official one
    flagged = (pl.col("homeTimeoutCalled") == True) | (pl.col("awayTimeoutCalled") == True)
    typed = (pl.col("type.text") == "Timeout") & (
        pl.col("text").fill_null("").str.contains(r"(?i)official|two[- ]minute") == False
    )
    team_timeout = flagged | typed
    if league == "cfb":
        # from 2024 college has a two-minute timeout, and ESPN books it as the team's ("Timeout Arkansas, clock 02:00")
        two_minute = pl.col("period").is_in([2, 4]) & (pl.col("start.TimeSecsRem") == 120)
        team_timeout = team_timeout & ~two_minute.fill_null(False)
    called = team_timeout.fill_null(False).cast(pl.Int32).cum_sum().over(_GAME)
    # the timeouts called before the previous down or kick: carried forward from each to the next
    before_prev = pl.when(action).then(called).shift(1).forward_fill().over(_GAME).fill_null(0)
    clock = pl.col("wallclock").str.to_datetime("%Y-%m-%dT%H:%M:%SZ", strict=False)
    prev_clock = pl.when(scrimmage).then(clock).shift(1).forward_fill().over([_GAME, _DRIVE])
    gap = pl.when(scrimmage).then((clock - prev_clock).dt.total_seconds().cast(pl.Float64))
    frozen = (gap == 0).sum().over(_GAME) > _FROZEN_CLOCK_SHARE * gap.is_not_null().sum().over(_GAME)
    # a gap after a 0 s one is measured from two snaps back (the stamp did not move)
    after_zero = pl.when(scrimmage).then(gap == 0).shift(1).forward_fill().over([_GAME, _DRIVE]).fill_null(False)
    return [
        (scrimmage & (called > before_prev)).cast(pl.Int8).alias("after_timeout"),
        # a backwards (CFB 2026: 455 snaps), zero or day-long gap is no elapsed time, and a game whose wallclock is
        # mostly frozen (an update time, not the snap's) has none
        pl.when((gap > 0) & (gap <= _MAX_SNAP_GAP) & ~frozen & ~after_zero).then(gap).alias("secs_since_prev_snap"),
    ]


def add_possession_flags(df: pl.DataFrame, *, league: Literal["cfb", "nfl"]) -> pl.DataFrame:
    """Add the possession-level flags to an ESPN football play frame (one game or many).

    A frame that already has the flags has them replaced, so calling this on a processed game is safe.

    Args:
        df: ``CFBPlayProcess`` / ``NFLPlayProcess`` play frame, with ``game_id``, ``game_play_number``,
            ``drive.id``, ``drive.result``, ``drive.team.abbreviation``, ``half``, ``period``,
            ``start.TimeSecsRem``, ``pos_score_diff_start``, ``start.yardsToEndzone``, ``scrimmage_play``, and
            (read when present) ``no_huddle``, ``kickoff_onside``, ``kickoff_play``, ``punt``, ``fg_attempt``,
            ``type.text``, ``text``, ``homeTimeoutCalled`` / ``awayTimeoutCalled`` and ``wallclock``.
        league: ``"cfb"`` or ``"nfl"``: which garbage-time rule applies, and whether overtime is college's.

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
            plays = add_possession_flags(proc.plays_frame, league="nfl")  # recomputes them

    See Also:
        * `nflfastR`_ -- nflverse's ``drive_start_transition``, this column's vocabulary and oracle
        * `cfbfastR`_ -- the CFB play-by-play these flags extend

    .. _nflfastR: https://www.nflfastr.com
    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    if league not in ("cfb", "nfl"):
        raise ValueError(f"league must be 'cfb' or 'nfl', not {league!r}")
    df = df.drop(*_OUTPUTS, strict=False)
    columns = [*df.columns, *_OUTPUTS]  # one order on every path, so frames concatenate
    if df.is_empty():
        return df.with_columns(
            pl.lit(None, pl.String).alias("drive_start_transition"),
            *(pl.lit(None, pl.Int8).alias(c) for c in _DRIVE_COLS[1:]),
            pl.lit(None, pl.Int8).alias("after_timeout"),
            pl.lit(None, pl.Float64).alias("secs_since_prev_snap"),
            pl.lit(None, pl.Int8).alias("garbage_time"),
        ).select(columns)
    missing = [c for c in _OPTIONAL if c not in df.columns]
    # an adapter may send an input with another dtype (CBS: an all-null Float64 wallclock); read it as the expected
    # one here when that loses nothing (all null, or an integer / boolean as another), and hand the caller's own column
    # back unchanged. Any other mismatch (a parsed Datetime wallclock) still raises rather than reading as null.
    retyped = [c for c in _OPTIONAL if c in df.columns and df.schema[c] != _OPTIONAL[c] and _retypable(df, c)]
    work = df.with_columns(
        *(pl.lit(None, _OPTIONAL[c]).alias(c) for c in missing),
        *(pl.col(c).cast(_OPTIONAL[c], strict=False) for c in retyped),
    )
    drives = _drive_table(work, league).select(_GAME, _DRIVE, *_DRIVE_COLS)
    return (
        work.with_row_index(_ROW)
        .sort([_GAME, _ORDER])
        .with_columns(*_snap_cols(league), _garbage_time(league))
        .join(drives, on=[_GAME, _DRIVE], how="left")
        .sort(_ROW)
        .select(columns)
        .with_columns(df.get_column(c) for c in retyped)
    )
