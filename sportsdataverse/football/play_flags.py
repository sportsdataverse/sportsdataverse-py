"""Per-play outcome flags for the ESPN football play frames, shared by ``CFBPlayProcess`` and ``NFLPlayProcess``.

* ``success_yards``: a run or pass gained at least 50% of the distance on 1st down, 70% on 2nd, all of it on 3rd or
  4th (or scored): the yards-based success rate, beside the frames' EPA-based ``EPA_success``. 2026: 41.6% of NFL
  run / pass plays, 42.4% of CFB ones.
* ``explosive_yards``: a run of 10 or more yards, or a pass of 15 or more (owner's thresholds, 2026-12-05).
  2026: 12.7% of NFL run / pass plays, 14.7% of CFB ones.
* ``fake_punt`` / ``fake_fg``: the kicking unit ran or passed instead of kicking. The NFL's text names the formation
  ("(Punt formation) M.Araiza right end ...", "(Field Goal formation) ..."); CFB's never does, so there the passer
  or rusher is a punter (``fake_punt``) or a place-kicker (``fake_fg``) on 4th down. Both count a botched snap the
  unit had to run with, as nflverse's play would.

Each is ``Int8`` 0/1 on a run or pass that counts (null on any other play and on a no-play), with the yards read from
ESPN's ``statYardage``.
"""

from __future__ import annotations

import polars as pl

__all__ = ["add_play_flags"]

#: Explosive-play thresholds (owner's choice, 2026-12-05): a run of 10+ yards, a pass of 15+.
EXPLOSIVE_RUSH_YARDS = 10
EXPLOSIVE_PASS_YARDS = 15
#: Share of the distance a run or pass must gain to succeed, by down (the 4th as the 3rd).
SUCCESS_SHARE = {1: 0.5, 2: 0.7, 3: 1.0, 4: 1.0}
_OUTPUTS = ("success_yards", "explosive_yards", "fake_punt", "fake_fg")


def _col(df: pl.DataFrame, name: str, dtype: type[pl.DataType]) -> pl.Expr:
    """``name``, or a typed null where an older feed lacks it."""
    return pl.col(name) if name in df.columns else pl.lit(None, dtype)


def add_play_flags(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``success_yards``, ``explosive_yards``, ``fake_punt`` and ``fake_fg`` to an ESPN football play frame.

    A frame that already has them has them replaced.

    Args:
        df: ``CFBPlayProcess`` / ``NFLPlayProcess`` play frame, with ``rush``, ``pass``, ``statYardage``,
            ``start.down``, ``start.distance`` and ``text``, and (read when present) ``penalty_no_play``,
            ``punt``, ``fg_attempt``, ``touchdown``, ``passer_player_position`` / ``rusher_player_position``.

    Returns:
        ``df`` with the four columns appended (see the module docstring).

    Example:
        On a processed game::

            from sportsdataverse.football.play_flags import add_play_flags
            plays = add_play_flags(proc.plays_frame)  # recomputes them

    See Also:
        * `cfbfastR`_ -- the CFB play-by-play these flags extend
        * `nflfastR`_ -- the NFL play-by-play these flags extend

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflfastR: https://www.nflfastr.com
    """
    df = df.drop(*_OUTPUTS, strict=False)
    rush = (pl.col("rush") == True).fill_null(False)
    passed = (pl.col("pass") == True).fill_null(False)
    no_play = (_col(df, "penalty_no_play", pl.Boolean) == True).fill_null(False)
    counts = (rush | passed) & ~no_play
    yards, down, distance = pl.col("statYardage"), pl.col("start.down"), pl.col("start.distance")
    share = down.replace_strict(SUCCESS_SHARE, default=None, return_dtype=pl.Float64)
    success = (yards >= share * distance) | (_col(df, "touchdown", pl.Boolean) == True)
    explosive = (rush & (yards >= EXPLOSIVE_RUSH_YARDS)) | (passed & (yards >= EXPLOSIVE_PASS_YARDS))
    text = pl.col("text").fill_null("")
    position = pl.coalesce(_col(df, "passer_player_position", pl.String), _col(df, "rusher_player_position", pl.String))
    kicked = (_col(df, "punt", pl.Boolean) == True) | (_col(df, "fg_attempt", pl.Boolean) == True)
    unit = counts & (kicked == False).fill_null(True)
    fourth = down == 4
    fake_punt = text.str.contains("(Punt formation)", literal=True) | (fourth & (position == "P"))
    fake_fg = text.str.contains("(Field Goal formation)", literal=True) | (fourth & position.is_in(["PK", "K"]))
    return df.with_columns(
        pl.when(counts).then(success.fill_null(False).cast(pl.Int8)).alias("success_yards"),
        pl.when(counts).then(explosive.fill_null(False).cast(pl.Int8)).alias("explosive_yards"),
        pl.when(counts).then((unit & fake_punt).fill_null(False).cast(pl.Int8)).alias("fake_punt"),
        pl.when(counts).then((unit & fake_fg).fill_null(False).cast(pl.Int8)).alias("fake_fg"),
    )
