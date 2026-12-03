"""Named in-tick event-order repairs for the ESPN basketball play-by-play (NBA, WNBA, MBB, WBB).

The basketball pbp event-order policy keeps ESPN's ``plays`` array as the base order (``game_play_number``
is the array position and never changes). Inside one clock tick the array follows ESPN's typing order,
which puts two kinds of rows in an impossible place. Two named repairs fix them, each moving one row
inside one tick:

* R1 ``andone_ft_after_basket`` (check C3): the shooter's lone non-technical free throw sits before that
  shooter's own made field goal at the same tick, with no rebound between them. The made field goal
  moves to just before the earliest foul or free throw of that trip at the tick.
* R2 ``putback_rebound_before_basket`` (check C4a): a player rebound whose nearest earlier shot is the
  same player's made field goal at the same tick. The rebound moves to just before that field goal
  (after R1 has placed it, so an and-one putback reads rebound, basket, foul, free throw).

A tick is a run of equal ``(period_number, clock_display_value)`` in array order. No row ever leaves its
tick, and every grouping is per ``game_id``, so nothing leaks across games.
"""

from __future__ import annotations

from collections.abc import Iterable

import polars as pl

__all__ = ["repair_espn_pbp_order"]

#: R1: the made field goal of an and-one keyed after its own free throw.
REPAIR_ANDONE = "andone_ft_after_basket"
#: R2: the putback rebound keyed after its own basket.
REPAIR_PUTBACK = "putback_rebound_before_basket"

#: ``order_source`` of a game the repairs left in ESPN's array order.
SOURCE_ARRAY = "espn_array"
#: ``order_source`` of a game in which R1 or R2 moved at least one row.
SOURCE_REPAIRED = "espn_array+R1/R2"

#: The columns :func:`repair_espn_pbp_order` appends, in order, with their dtypes.
ORDER_COLUMNS: dict[str, pl.DataType] = {
    "order_index": pl.Int64(),
    "order_repair": pl.String(),
    "order_source": pl.String(),
}

_TICK_COLUMNS = ("period_number", "clock_display_value")
#: A foul row's ``type_text`` (the roles module's foul mask): ESPN types a blocking foul "Shooting Block" /
#: "PersonalBlock" and a take foul "PersonalTake", with no "foul" in the name.
_FOUL = r"(?i)foul|charge|technical|flagrant|take|personal ?block|shooting ?block"
_GAME = "__game"


def _col(df: pl.DataFrame, name: str, dtype: pl.DataType) -> pl.Expr:
    """The column if the frame has it, else an all-null literal (older seasons lack some columns)."""
    return pl.col(name) if name in df.columns else pl.lit(None, dtype=dtype)


def _flags(df: pl.DataFrame) -> pl.DataFrame:
    """Add the row kinds the two repairs read (the event-order audit's ESPN definitions).

    ``__ft``: a free throw (``type_text`` matches ``free ?throw``, or ``points_attempted`` is 1);
    ``__fgm``: a made field goal (``scoring_play`` with ``score_value`` 2, 3 or null, not a free throw);
    ``__shot``: a made or missed field goal or a non-technical free throw; ``__reb``: a player rebound
    (not dead ball, ``athlete_id_1`` set); ``__foul`` / ``__tov``: a foul / turnover row.
    """
    tt = _col(df, "type_text", pl.String()).fill_null("")
    scoring = _col(df, "scoring_play", pl.Boolean())
    shooting = _col(df, "shooting_play", pl.Boolean())
    value = _col(df, "score_value", pl.Int32())
    attempted = _col(df, "points_attempted", pl.Int32())
    player = _col(df, "athlete_id_1", pl.Int32())
    is_ft = tt.str.contains(r"(?i)free ?throw") | (attempted == 1).fill_null(False)
    ft_tech = tt.str.contains(r"(?i)technical")
    fgm = ((scoring == True) & (value.is_in([2, 3]) | value.is_null()) & ~is_ft).fill_null(False)
    fga_miss = ((shooting == True) & (scoring != True) & ~is_ft).fill_null(False)
    reb = tt.str.contains(r"(?i)rebound") & ~tt.str.contains(r"(?i)dead ?ball") & player.is_not_null()
    tov = tt.str.contains(r"(?i)turnover")
    return df.with_columns(
        is_ft.alias("__ft"),
        ft_tech.alias("__ft_tech"),
        fgm.alias("__fgm"),
        (fgm | fga_miss | (is_ft & ~ft_tech)).alias("__shot"),
        reb.alias("__reb"),
        player.alias("__player"),
        (tt.str.contains(_FOUL) & ~is_ft & ~tov).alias("__foul"),
        tov.alias("__tov"),
    )


def _detect(df: pl.DataFrame) -> pl.DataFrame:
    """Per-row R1 / R2 detection on a frame in ESPN array order (one or more games).

    Expects ``__game`` (the game key) and the ``_flags`` columns. Adds ``__pos`` (0-based array position in
    the game), ``__tick`` (tick number in the game), ``__r1`` (an R1 free throw), ``__r2`` (an R2 rebound),
    ``__r1_fg`` (the position of the field goal R1 moves), ``__r1_to`` (the position R1 moves it before)
    and ``__r2_fg`` (the position of the field goal the R2 rebound moves before).
    """
    g = _GAME
    per, clk = (pl.col(c) for c in _TICK_COLUMNS)
    new_tick = per.ne_missing(per.shift(1)) | clk.ne_missing(clk.shift(1))
    df = df.with_columns(
        pl.int_range(pl.len(), dtype=pl.Int64).over(g).alias("__pos"),
        new_tick.cast(pl.Int64).cum_sum().over(g).alias("__tick"),
    )
    # a trip: the rows after the tick's last shot / rebound / turnover, up to and including the next one
    stop = (pl.col("__shot") | pl.col("__reb") | pl.col("__tov")).cast(pl.Int64)
    df = df.with_columns((stop.cum_sum() - stop).over(g, "__tick").alias("__seg"))
    event = pl.struct(m=pl.col("__fgm"), p=pl.col("__player"), t=pl.col("__tick"), pos=pl.col("__pos"))
    df = df.with_columns(
        # nearest earlier shot (field goal or non-technical free throw) in the game
        pl.when(pl.col("__shot")).then(event).otherwise(None).shift(1).forward_fill().over(g).alias("__ls"),
        # nearest later made field goal or player rebound in the game
        pl.when(pl.col("__fgm") | pl.col("__reb"))
        .then(event)
        .otherwise(None)
        .shift(-1)
        .backward_fill()
        .over(g)
        .alias("__nx"),
        # the shooter's non-technical free throws at this tick (an and-one trip has exactly one)
        (pl.col("__ft") & ~pl.col("__ft_tech")).cast(pl.Int64).sum().over(g, "__tick", "__player").alias("__ft_n"),
        # the earliest foul of the trip
        pl.when(pl.col("__foul"))
        .then(pl.col("__pos"))
        .otherwise(None)
        .min()
        .over(g, "__tick", "__seg")
        .alias("__trip_foul"),
    )
    ls, nx = pl.col("__ls"), pl.col("__nx")
    r2 = (
        pl.col("__reb")
        & ls.struct.field("m")
        & (ls.struct.field("p") == pl.col("__player"))
        & (ls.struct.field("t") == pl.col("__tick"))
    ).fill_null(False)
    r1 = (
        pl.col("__ft")
        & ~pl.col("__ft_tech")
        & nx.struct.field("m")
        & (nx.struct.field("p") == pl.col("__player"))
        & (nx.struct.field("t") == pl.col("__tick"))
        & (pl.col("__ft_n") == 1)
    ).fill_null(False)
    return df.with_columns(
        r1.alias("__r1"),
        r2.alias("__r2"),
        pl.when(r1).then(nx.struct.field("pos")).otherwise(None).alias("__r1_fg"),
        pl.when(r1).then(pl.min_horizontal("__trip_foul", "__pos")).otherwise(None).alias("__r1_to"),
        pl.when(r2).then(ls.struct.field("pos")).otherwise(None).alias("__r2_fg"),
    )


def _game_filter(df: pl.DataFrame, games: Iterable[int | str] | None) -> pl.Expr:
    """Whether each row's game is one the repairs may touch."""
    if games is None:
        return pl.lit(True)
    if "game_id" not in df.columns:
        raise ValueError("repair_espn_pbp_order(games=...) needs a game_id column")
    wanted = pl.Series(list(games)).cast(df.schema["game_id"], strict=True)
    return pl.col("game_id").is_in(wanted.implode())


def repair_espn_pbp_order(pbp: pl.DataFrame, *, games: Iterable[int | str] | None = None) -> pl.DataFrame:
    """Apply the named in-tick order repairs R1 and R2 to ESPN basketball play-by-play.

    ESPN's ``plays`` array is clock-ordered, but inside one clock tick it follows ESPN's typing order. Two
    named repairs of the basketball pbp event-order policy fix the impossible placements that order
    produces. Each acts inside one tick (a run of equal ``(period_number, clock_display_value)`` in array
    order) and moves one row:

    * R1 ``andone_ft_after_basket``: the shooter's lone non-technical free throw at a tick comes before that
      shooter's made field goal at the same tick, with no rebound between. The field goal moves to just
      before the earliest foul or free throw of that trip (the rows after the tick's previous shot,
      rebound or turnover).
    * R2 ``putback_rebound_before_basket``: a player rebound whose nearest earlier shot is the same player's
      made field goal at the same tick. The rebound moves to just before that field goal, wherever R1 put
      it.

    Detection matches the event-order audit's checks C3 (``andone_ft_first``) and C4a (``putback_after``).
    Rows are never added, dropped or edited, ``game_play_number`` keeps ESPN's array position, and no row
    leaves its tick. Every operation is grouped by ``game_id``. Score columns are left as they are: the
    ``helper_<lg>_play_by_play(..., order_repairs=True)`` builders run this before they rebuild the running
    score, so their score follows the repaired order, and they repair only games whose score they rebuild
    (``score_source == "rebuilt"``). A game that keeps ESPN's posted scores is left alone, because a moved
    basket carries the score ESPN posted after its free throw and would make the score dip; pass
    ``games=`` to do the same on a released frame.

    Args:
        pbp: ESPN basketball play-by-play for one or more games, each game's rows in ESPN's array order
            (as ``helper_<lg>_play_by_play`` and ``load_<lg>_pbp`` return them). Reads ``game_id`` (a frame
            without it is one game), ``period_number``, ``clock_display_value``, ``type_text``,
            ``athlete_id_1``, ``scoring_play``, ``shooting_play``, ``score_value`` and
            ``points_attempted``; a missing one of the last six is read as null.
        games: Only repair these ``game_id`` values; the other games keep the array order
            (``order_source`` ``"espn_array"``). None (default) repairs every game.

    Returns:
        pl.DataFrame: The same rows sorted into the repaired order (games in their first-appearance order),
        with three columns appended: ``order_index`` (Int64, 0-based position in the repaired order within
        the game), ``order_repair`` (String: ``"andone_ft_after_basket"`` or
        ``"putback_rebound_before_basket"`` on a row a repair moved, else null) and ``order_source``
        (String, the same on every row of a game: ``"espn_array+R1/R2"`` where a repair moved a row, else
        ``"espn_array"``). Existing columns of those names are replaced. A zero-row ``pbp`` comes back
        with the three columns added.

    Raises:
        ValueError: When a non-empty ``pbp`` lacks ``period_number`` or ``clock_display_value``, or
            ``games`` is given and ``pbp`` has no ``game_id``.

    Example:
        Quick start::

            from sportsdataverse.basketball.espn_order_repairs import repair_espn_pbp_order
            from sportsdataverse.nba import load_nba_pbp
            pbp = load_nba_pbp(seasons=[2015])
            fixed = repair_espn_pbp_order(pbp)
            print(fixed["order_repair"].value_counts())

        Repair only the games whose running score is rebuilt::

            import polars as pl
            rebuilt = pbp.filter(pl.col("score_source") == "rebuilt")["game_id"].unique()
            fixed = repair_espn_pbp_order(pbp, games=rebuilt)

        Pipeline next step (the rows a repair moved)::

            fixed.filter(pl.col("order_repair").is_not_null()).select("game_id", "game_play_number", "order_index")

        See Also:
            * `hoopR`_ -- NBA and men's college play-by-play in R
            * `wehoop`_ -- WNBA and women's college play-by-play in R

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    base = pbp.drop([c for c in ORDER_COLUMNS if c in pbp.columns])
    if base.height == 0:
        return base.with_columns([pl.lit(None, dtype=t).alias(c) for c, t in ORDER_COLUMNS.items()])
    missing = [c for c in _TICK_COLUMNS if c not in base.columns]
    if missing:
        raise ValueError(f"repair_espn_pbp_order needs the columns {missing}")
    keep = base.columns
    game = pl.col("game_id") if "game_id" in base.columns else pl.lit(0)
    df = _detect(_flags(base.with_columns(game.alias(_GAME), pl.int_range(pl.len(), dtype=pl.Int64).alias("__row"))))
    allowed = _game_filter(base, games)
    df = _sort_keys(df.with_columns((pl.col("__r1") & allowed).alias("__r1"), (pl.col("__r2") & allowed).alias("__r2")))
    df = (
        df.with_columns(pl.col("__row").min().over(_GAME).alias("__first"))
        .sort("__first", "__key", "__pos")
        .with_columns(
            pl.int_range(pl.len(), dtype=pl.Int64).over(_GAME).alias("order_index"),
            pl.when(pl.col("order_repair").is_not_null().any().over(_GAME))
            .then(pl.lit(SOURCE_REPAIRED))
            .otherwise(pl.lit(SOURCE_ARRAY))
            .alias("order_source"),
        )
    )
    return df.select(*keep, *(pl.col(c).cast(t) for c, t in ORDER_COLUMNS.items()))


def _sort_keys(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``__key`` (the repaired sort key within the game) and ``order_repair`` from the ``_detect`` flags."""
    # R1: the field goal's sort key goes just before the trip's first row
    r1 = (
        df.filter(pl.col("__r1"))
        .select(_GAME, pl.col("__r1_fg").alias("__pos"), (pl.col("__r1_to").cast(pl.Float64) - 0.5).alias("__k1"))
        .unique(subset=[_GAME, "__pos"], keep="first", maintain_order=True)
    )
    df = df.join(r1, on=[_GAME, "__pos"], how="left", maintain_order="left").with_columns(
        pl.when(pl.col("__k1").is_not_null()).then(pl.lit(REPAIR_ANDONE)).otherwise(None).alias("__moved"),
        pl.coalesce("__k1", pl.col("__pos").cast(pl.Float64)).alias("__k1"),
    )
    # R2: the rebound's sort key goes just before its field goal's (after R1, if R1 moved it)
    fg_key = df.select(_GAME, pl.col("__pos").alias("__r2_fg"), (pl.col("__k1") - 0.25).alias("__k2"))
    return df.join(fg_key, on=[_GAME, "__r2_fg"], how="left", maintain_order="left").with_columns(
        pl.when(pl.col("__r2")).then(pl.col("__k2")).otherwise(pl.col("__k1")).alias("__key"),
        pl.when(pl.col("__r2")).then(pl.lit(REPAIR_PUTBACK)).otherwise(pl.col("__moved")).alias("order_repair"),
    )
