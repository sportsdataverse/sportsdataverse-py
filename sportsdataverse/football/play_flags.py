"""Per-play outcome flags for the ESPN football play frames, shared by ``CFBPlayProcess`` and ``NFLPlayProcess``.

* ``success_yards``: a run or pass gained at least 50% of the distance on 1st down, 70% on 2nd, all of it on 3rd or
  4th (or the offense scored): the yards-based success rate, beside the frames' EPA-based ``EPA_success``. 2026:
  41.7% of NFL run / pass plays, 42.3% of CFB ones.
* ``explosive_yards``: a run of 10 or more yards, or a pass of 15 or more (owner's thresholds, 2026-12-05).
  2026: 12.4% of NFL run / pass plays, 14.5% of CFB ones.
* ``fake_punt`` / ``fake_fg``: the kicking unit ran or passed instead of kicking. The NFL's text names the formation
  ("(Punt formation) M.Araiza right end ...", "(Field Goal formation) ..."); CFB's never does, so there the passer
  or rusher is a punter (``fake_punt``) or a place-kicker (``fake_fg``) on 4th down, so a CFB fake run by an
  up-back is missed, and a fake field goal by a punter who holds counts as ``fake_punt``. Both count a botched
  snap the unit had to run with, as nflverse's play would.

Each is ``Int8`` 0/1 on a run or pass that counts, a sack counting as a pass (nflfastR's dropback), and null on any
other play, a no-play, a kneel-down or a spike. The yards are the offense's own (``yds_rushed``, ``yds_sacked``,
``yds_receiving``, 0 on an incompletion), never ``statYardage``, which carries penalty yards and a turnover's return;
a run or sack whose yards the feed lost has null ``success_yards`` / ``explosive_yards``.
An interception or lost fumble (``turnover_vec``) is never a success or explosive, its return touchdown included.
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


def _typed(df: pl.DataFrame, name: str, dtype: type[pl.DataType]) -> pl.Expr:
    """``name``, cast to ``dtype`` when it is all-null: polars 2 types that ``pl.Null``, which ``.str`` and
    ``replace_strict`` reject."""
    return pl.col(name).cast(dtype) if df.schema.get(name) == pl.Null else pl.col(name)


def _col(df: pl.DataFrame, name: str, dtype: type[pl.DataType]) -> pl.Expr:
    """``name`` (typed if all-null), or a typed null where an older feed lacks it."""
    return _typed(df, name, dtype) if name in df.columns else pl.lit(None, dtype)


def add_play_flags(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``success_yards``, ``explosive_yards``, ``fake_punt`` and ``fake_fg`` to an ESPN football play frame.

    A frame that already has them has them replaced.

    Args:
        df: ``CFBPlayProcess`` / ``NFLPlayProcess`` play frame, with ``rush``, ``pass``, ``start.down``,
            ``start.distance`` and ``text``, and (read when present) ``yds_rushed``, ``yds_sacked``,
            ``yds_receiving``, ``sack``, ``turnover_vec``, ``touchdown``, ``penalty_no_play``,
            ``kneel_down``, ``qb_spike``, ``punt``, ``fg_attempt``, ``passer_player_position`` /
            ``rusher_player_position``.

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

    def flag(name: str) -> pl.Expr:
        return (_col(df, name, pl.Boolean).cast(pl.Boolean) == True).fill_null(False)

    counts = (rush | passed) & ~flag("penalty_no_play") & ~flag("kneel_down") & ~flag("qb_spike")
    # the offense's own yards: statYardage carries penalty yards and a turnover's return yards. A pass reads
    # yds_receiving, null on an incompletion (0), since older NFL feeds leave `completion` False on completions.
    yards = (
        pl.when(rush)
        .then(_col(df, "yds_rushed", pl.Int64))
        .when(flag("sack"))
        .then(_col(df, "yds_sacked", pl.Int64))
        .otherwise(_col(df, "yds_receiving", pl.Int64).fill_null(0))
    )
    down, distance = _typed(df, "start.down", pl.Int64), _typed(df, "start.distance", pl.Int64)
    share = down.replace_strict(SUCCESS_SHARE, default=None, return_dtype=pl.Float64)
    # an interception or lost fumble never succeeds, nor does its return touchdown; a lost fumble can keep the type Rush
    kept = ~flag("turnover_vec") & ~flag("pos_fumble_lost")
    success = kept & ((yards >= share * distance).fill_null(False) | flag("touchdown"))
    explosive = kept & (
        (rush & (yards >= EXPLOSIVE_RUSH_YARDS)) | (passed & (yards >= EXPLOSIVE_PASS_YARDS))
    ).fill_null(False)
    measured = counts & yards.is_not_null()  # a run or sack whose yards the feed lost gets no yardage flag
    text = pl.col("text").fill_null("")
    position = pl.coalesce(_col(df, "passer_player_position", pl.String), _col(df, "rusher_player_position", pl.String))
    unit = ~(flag("punt") | flag("fg_attempt"))
    fourth = down == 4
    fake_punt = text.str.contains("(Punt formation)", literal=True) | (fourth & (position == "P"))
    fake_fg = text.str.contains("(Field Goal formation)", literal=True) | (fourth & position.is_in(["PK", "K"]))
    return df.with_columns(
        pl.when(measured).then(success.cast(pl.Int8)).alias("success_yards"),
        pl.when(measured).then(explosive.cast(pl.Int8)).alias("explosive_yards"),
        pl.when(counts).then((unit & fake_punt).fill_null(False).cast(pl.Int8)).alias("fake_punt"),
        pl.when(counts).then((unit & fake_fg).fill_null(False).cast(pl.Int8)).alias("fake_fg"),
    )
