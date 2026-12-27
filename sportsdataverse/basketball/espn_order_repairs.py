"""Named in-tick event-order repairs for the ESPN basketball play-by-play (NBA, WNBA, MBB, WBB).

The basketball pbp event-order policy keeps ESPN's ``plays`` array as the base order (``game_play_number``
is the array position and never changes). Inside one clock tick the array follows ESPN's typing order,
which puts two kinds of rows in an impossible place. Two named repairs fix them, each moving one row
inside one tick:

* R1 ``andone_ft_after_basket`` (check C3): the shooter's lone non-technical free throw sits before that
  shooter's own made field goal at the same tick, with no rebound of any kind (team rebounds included)
  between them, the free throw does not already follow that shooter's made field goal at the tick, and
  the other team commits a foul at the tick (a lone free throw without one is a 1-and-1 or a bonus trip,
  not an and-one). The made field goal moves to just before the earliest foul or free throw of that trip.
* R2 ``putback_rebound_before_basket`` (check C4a): a player rebound whose nearest earlier shot is the
  same player's made field goal at the same tick. The rebound moves to just before that field goal
  (after R1 has placed it, so an and-one putback reads rebound, basket, foul, free throw). ESPN types
  some of these "Defensive Rebound"; they fit the same definition and move the same way.

A tick is a run of equal ``(period_number, clock_display_value)`` in array order. No row ever leaves its
tick, and every grouping is per ``game_id``, so nothing leaks across games. Inside a moved tick the columns
ESPN derives from neighboring rows (``end_*_seconds_remaining`` and the ``lag_`` / ``lead_`` period columns)
keep their array-order sequence by position, and a rebuilt running score is summed again from the score
entering the tick.
"""

from __future__ import annotations

import re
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
#: ``order_source`` of a game the builders left in array order although a repair applies: it keeps ESPN's
#: posted scores, which would dip if a basket moved (``helper_<lg>_play_by_play(..., order_repairs=True)``).
SOURCE_SCORES_KEPT = "espn_array+scores_kept"
#: ``order_source`` of an NBA / WNBA game placed inside its ticks by the stats.nba.com v3 event order
#: (:func:`sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`).
SOURCE_V3 = "v3_placement"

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
#: Columns ESPN derives from the neighboring row in array order: inside a moved tick they keep their
#: array-order sequence by position (``end_*`` is the next row's start in college feeds and the previous
#: row's in NBA / WNBA ones; the period never changes inside a tick).
_POSITIONAL = r"^(end_\w+_seconds_remaining|(lag|lead)_(qtr|period|half|game_half))$"
#: Columns the re-score of a moved rebuilt game reads; without one the score columns are left as they are.
_RESCORE_INPUTS = (
    "score_source",
    "scoring_play",
    "score_value",
    "type_text",
    "team_id",
    "home_team_id",
    "away_team_id",
    "home_score",
    "away_score",
)


def _col(df: pl.DataFrame, name: str, dtype: pl.DataType) -> pl.Expr:
    """The column if the frame has it, else an all-null literal (older seasons lack some columns)."""
    return pl.col(name) if name in df.columns else pl.lit(None, dtype=dtype)


def _flags(df: pl.DataFrame) -> pl.DataFrame:
    """Add the row kinds the two repairs read (the event-order audit's ESPN definitions).

    ``__ft``: a free throw (``type_text`` matches ``free[ _]?throw``, or ``points_attempted`` is 1);
    ``__fgm``: a made field goal (``scoring_play`` with ``score_value`` 2, 3 or null, not a free throw);
    ``__shot``: a made or missed field goal or a non-technical free throw; ``__reb``: a player rebound
    (not dead ball, ``athlete_id_1`` set); ``__reb_any``: any rebound row (team and dead-ball included);
    ``__foul`` / ``__tov``: a foul / turnover row; ``__team``: ``team_id`` (a foul row's is the fouling team).
    """
    tt = _col(df, "type_text", pl.String()).fill_null("")
    scoring = _col(df, "scoring_play", pl.Boolean())
    shooting = _col(df, "shooting_play", pl.Boolean())
    value = _col(df, "score_value", pl.Int32())
    attempted = _col(df, "points_attempted", pl.Int32())
    player = _col(df, "athlete_id_1", pl.Int32())
    is_ft = tt.str.contains(r"(?i)free[ _]?throw") | (attempted == 1).fill_null(False)
    ft_tech = tt.str.contains(r"(?i)technical")
    # compares, not is_in: score_value is Float64 after a pandas round trip, and is_in([2, 3]) raises on it
    fgm = ((scoring == True) & ((value == 2) | (value == 3) | value.is_null()) & (is_ft == False)).fill_null(False)
    fga_miss = ((shooting == True) & (scoring != True) & (is_ft == False)).fill_null(False)
    reb = tt.str.contains(r"(?i)rebound") & (tt.str.contains(r"(?i)dead ?ball") == False) & player.is_not_null()
    tov = tt.str.contains(r"(?i)turnover")
    return df.with_columns(
        is_ft.alias("__ft"),
        ft_tech.alias("__ft_tech"),
        fgm.alias("__fgm"),
        (fgm | fga_miss | (is_ft & (ft_tech == False))).alias("__shot"),
        reb.alias("__reb"),
        tt.str.contains(r"(?i)rebound").alias("__reb_any"),
        player.alias("__player"),
        (tt.str.contains(_FOUL) & (is_ft == False) & (tov == False)).alias("__foul"),
        tov.alias("__tov"),
        _col(df, "team_id", pl.Int64()).alias("__team"),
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
        pl.when(pl.col("__shot") == True).then(event).otherwise(None).shift(1).forward_fill().over(g).alias("__ls"),
        # nearest later made field goal or rebound (any rebound, team ones included: R1 never crosses one)
        pl.when((pl.col("__fgm") == True) | (pl.col("__reb_any") == True))
        .then(event)
        .otherwise(None)
        .shift(-1)
        .backward_fill()
        .over(g)
        .alias("__nx"),
        # the shooter's non-technical free throws at this tick (an and-one trip has exactly one)
        ((pl.col("__ft") == True) & (pl.col("__ft_tech") == False))
        .cast(pl.Int64)
        .sum()
        .over(g, "__tick", "__player")
        .alias("__ft_n"),
        # fouls at the tick by a team other than this row's (an and-one needs one: a 1-and-1 has none)
        (_team_fouls().sum().over(g, "__tick") - _team_fouls().sum().over(g, "__tick", "__team")).alias("__opp_fouls"),
        # the earliest foul of the trip
        pl.when(pl.col("__foul") == True)
        .then(pl.col("__pos"))
        .otherwise(None)
        .min()
        .over(g, "__tick", "__seg")
        .alias("__trip_foul"),
    )
    ls, nx = pl.col("__ls"), pl.col("__nx")
    # the nearest earlier shot is this row's player's made field goal at this tick
    after_own_basket = (
        (ls.struct.field("m") == True)
        & (ls.struct.field("p") == pl.col("__player"))
        & (ls.struct.field("t") == pl.col("__tick"))
    ).fill_null(False)
    r2 = ((pl.col("__reb") == True) & after_own_basket).fill_null(False)
    r1 = (
        (pl.col("__ft") == True)
        & (pl.col("__ft_tech") == False)
        & (nx.struct.field("m") == True)
        & (nx.struct.field("p") == pl.col("__player"))
        & (nx.struct.field("t") == pl.col("__tick"))
        & (pl.col("__ft_n") == 1)
        & (after_own_basket == False)  # an and-one already in order: a later basket is not its own
        & pl.col("__team").is_not_null()
        & (pl.col("__opp_fouls") > 0)
    ).fill_null(False)
    return df.with_columns(
        r1.alias("__r1"),
        r2.alias("__r2"),
        pl.when(r1).then(nx.struct.field("pos")).otherwise(None).alias("__r1_fg"),
        pl.when(r1).then(pl.min_horizontal("__trip_foul", "__pos")).otherwise(None).alias("__r1_to"),
        pl.when(r2).then(ls.struct.field("pos")).otherwise(None).alias("__r2_fg"),
    )


def _team_fouls() -> pl.Expr:
    """1 on a foul row with a team, else 0 (Int64)."""
    return ((pl.col("__foul") == True) & pl.col("__team").is_not_null()).cast(pl.Int64)


def _game_filter(df: pl.DataFrame, games: Iterable[int | str] | None, caller: str = "repair_espn_pbp_order") -> pl.Expr:
    """Whether each row's game is one the repairs may touch (``ValueError``, naming ``caller``, on an id
    ``game_id`` cannot hold)."""
    if games is None:
        return pl.lit(True)
    ids = list(games)
    try:
        wanted = pl.Series(ids).cast(df.schema["game_id"], strict=True)
    except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError, TypeError, OverflowError) as e:
        raise ValueError(f"{caller}(games=...) has ids that are not {df.schema['game_id']}: {ids!r}") from e
    return pl.col("game_id").is_in(wanted.implode())


def repair_espn_pbp_order(pbp: pl.DataFrame, *, games: Iterable[int | str] | None = None) -> pl.DataFrame:
    """Apply the named in-tick order repairs R1 and R2 to ESPN basketball play-by-play.

    ESPN's ``plays`` array is clock-ordered, but inside one clock tick it follows ESPN's typing order. Two
    named repairs of the basketball pbp event-order policy fix the impossible placements that order
    produces. Each acts inside one tick (a run of equal ``(period_number, clock_display_value)`` in array
    order) and moves one row:

    * R1 ``andone_ft_after_basket``: the shooter's lone non-technical free throw at a tick comes before that
      shooter's made field goal at the same tick, with no rebound of any kind between (team rebounds
      included; a turnover does not stop it), and the free throw does not already follow that shooter's
      made field goal at the tick. The field goal moves to just before the earliest foul or free throw of
      that trip (the rows after the tick's previous shot, rebound or turnover).
    * R2 ``putback_rebound_before_basket``: a player rebound whose nearest earlier shot is the same player's
      made field goal at the same tick (ESPN types some "Defensive Rebound"). The rebound moves to just
      before that field goal, wherever R1 put it.

    Detection follows the event-order audit's checks C3 (``andone_ft_first``) and C4a (``putback_after``).
    Each game is first put back in ESPN's array order (``game_play_number``, when the frame has it), so a
    second call returns the same rows and the same provenance. Rows are never added or dropped,
    ``game_play_number`` keeps the array position, no row leaves its tick, and every operation is grouped
    by ``game_id``. A game whose ``score_source`` is ``"rebuilt"`` and whose rows moved (a repair moved one,
    or the frame came in another order than the array order) gets its ``home_score`` / ``away_score`` summed
    again inside each tick in the repaired order (the builders' rule, crediting ``home_team_id`` /
    ``away_team_id``), from the score entering the tick: the tick's lowest score less that row's points, so
    the result does not depend on the order the rows came in, and the rebuilt score never dips. A game
    whose ESPN scores are kept or patched (``score_source`` ``"espn"`` or ``"patched"``, or no
    ``score_source``) keeps its score columns: a moved basket carries the score of the row it was posted
    on, after its free throw, and the score dips. The ``helper_<lg>_play_by_play(...,
    order_repairs=True)`` builders repair only rebuilt games; pass ``games=`` to do the same.

    Args:
        pbp: ESPN basketball play-by-play for one or more games (``helper_<lg>_play_by_play`` or
            ``load_<lg>_pbp`` output). Reads ``game_id`` (a frame without it is one game),
            ``game_play_number`` (else the rows are taken as array order), ``period_number``,
            ``clock_display_value``, ``type_text``, ``athlete_id_1``, ``scoring_play``, ``shooting_play``,
            ``score_value`` and ``points_attempted`` (a missing one of the last six reads as null), and for
            the re-score ``score_source``, ``team_id``, ``home_team_id`` and ``away_team_id``.
        games: Only repair these ``game_id`` values; the other games keep the array order
            (``order_source`` ``"espn_array"``). None (default) repairs every game.

    Returns:
        pl.DataFrame: The same rows in the repaired order (games in first-appearance order) with three
        columns appended: ``order_index`` (Int64, 0-based position in the repaired order within the game),
        ``order_repair`` (String: ``"andone_ft_after_basket"`` or ``"putback_rebound_before_basket"`` on a
        moved row, else null) and ``order_source`` (String, per game: ``"espn_array+R1/R2"`` where a repair
        moved a row, else ``"espn_array"``). Existing columns of those names are replaced in place (a frame
        that already has all three keeps their positions). Inside a moved tick, ``end_*_seconds_remaining``
        and the ``lag_`` / ``lead_`` period columns keep their array-order sequence by position. A zero-row
        ``pbp`` comes back with the three columns added.

    Raises:
        ValueError: When a non-empty ``pbp`` lacks ``period_number`` or ``clock_display_value``, or
            ``games`` is given and ``pbp`` (empty or not) has no ``game_id`` or holds an id ``game_id``
            cannot take.

    Example:
        Quick start::

            from sportsdataverse.basketball.espn_order_repairs import repair_espn_pbp_order
            from sportsdataverse.nba import load_nba_pbp
            pbp = load_nba_pbp(seasons=[2015])
            fixed = repair_espn_pbp_order(pbp)
            print(fixed["order_repair"].value_counts())

        Repair only the games whose running score is rebuilt (the builders' choice)::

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
    # a frame that already has the order columns keeps them where they are (a second call moves nothing)
    out = pbp.columns if set(ORDER_COLUMNS).issubset(pbp.columns) else [*base.columns, *ORDER_COLUMNS]
    if games is not None and "game_id" not in base.columns:
        raise ValueError("repair_espn_pbp_order(games=...) needs a game_id column")
    allowed = _game_filter(base, games)
    if base.height == 0:
        empty = base.with_columns([pl.lit(None, dtype=t).alias(c) for c, t in ORDER_COLUMNS.items()])
        return empty.select(out)
    missing = [c for c in _TICK_COLUMNS if c not in base.columns]
    if missing:
        raise ValueError(f"repair_espn_pbp_order needs the columns {missing}")
    df = _rescore(_reorder(_sort_keys(_detect(_flags(_array_order(base, _source_order(pbp)))), allowed)))
    return df.select(pl.col(c).cast(ORDER_COLUMNS[c]) if c in ORDER_COLUMNS else pl.col(c) for c in out)


def _reorder(df: pl.DataFrame) -> pl.DataFrame:
    """Sort into the repaired order and add ``order_index`` and ``order_source``.

    ESPN's neighbor-derived columns keep their sequence by position inside the tick: the one they had in the
    frame's own order (:func:`_own_order`: the input's ``order_index`` on a second call, else the array
    order), whatever order the rows arrived in.
    """
    return df.sort("__first", "__key", "__pos").with_columns(
        pl.int_range(pl.len(), dtype=pl.Int64).over(_GAME).alias("order_index"),
        pl.when(pl.col("order_repair").is_not_null().any().over(_GAME))
        .then(pl.lit(SOURCE_REPAIRED))
        .otherwise(pl.lit(SOURCE_ARRAY))
        .alias("order_source"),
        *(pl.col(c).sort_by(_own_order()).over(_GAME, "__tick") for c in df.columns if re.match(_POSITIONAL, c)),
    )


def _source_order(frame: pl.DataFrame) -> pl.Series | None:
    """The input's ``order_index`` (the order a previous call put it in), or None for a frame without one."""
    return frame["order_index"].cast(pl.Int64, strict=False) if "order_index" in frame.columns else None


def _own_order() -> pl.Expr:
    """The order the frame's columns were sequenced in: the input's ``order_index`` (a frame a previous call
    ordered), else the array position ``__pos``. Neither depends on the order the rows arrived in."""
    return pl.coalesce("__src", "__pos")


def _array_order(base: pl.DataFrame, source_order: pl.Series | None = None) -> pl.DataFrame:
    """Add the game key ``__game``, its first row ``__first`` and the input's ``order_index`` (``__src``, from
    ``source_order``), and put each game in ESPN's array order.

    Games keep their first-appearance order; inside a game the rows sort by ``game_play_number`` (the array
    position), so a frame already in the repaired order goes back to the order the repairs detect on.
    """
    game = pl.col("game_id") if "game_id" in base.columns else pl.lit(0)
    src = (
        source_order.cast(pl.Int64).alias("__src")
        if source_order is not None
        else pl.lit(None, pl.Int64).alias("__src")
    )
    df = base.with_columns(game.alias(_GAME), pl.int_range(pl.len(), dtype=pl.Int64).alias("__row"), src)
    df = df.with_columns(pl.col("__row").min().over(_GAME).alias("__first"))
    by = ["__first", "game_play_number", "__row"] if "game_play_number" in base.columns else ["__first", "__row"]
    return df.sort(by, nulls_last=True)


def scoring_points() -> pl.Expr:
    """Points a row adds to the running score: the builders' rebuild rule.

    ``score_value`` on a scoring play, 1 on a made free throw ESPN shipped with ``scoreValue`` 0 (NBA / WNBA
    2013-2019), else 0 (Int32).
    """
    return (
        pl.when(pl.col("scoring_play") == True)
        .then(
            pl.when(pl.col("score_value") > 0)
            .then(pl.col("score_value"))
            .when(pl.col("type_text").str.contains(r"(?i)free[ _]?throw"))
            .then(1)
            .otherwise(0)
        )
        .otherwise(0)
        .fill_null(0)
        .cast(pl.Int32)
    )


def _rescore(df: pl.DataFrame) -> pl.DataFrame:
    """Sum ``home_score`` / ``away_score`` again inside each tick of a moved or v3-placed game whose score is rebuilt.

    A rebuilt score is a running sum in the frame's row order, so a moved basket would carry a later total. A
    game counts as moved when a repair moved a row, when it is v3-placed, or when its rows come back in an order
    other than the frame's own (:func:`_own_order`: a placed or repaired frame returned to array order). Each
    tick starts from the score entering it, the lowest score in the tick less that row's points (a running
    sum's lowest value before a row's points is the score entering the tick, so the input's row order does not
    matter), and is summed again in the repaired order: the score stays monotone, every tick ends where it did,
    a game no repair moved keeps its scores, and a frame that starts mid-game (one period, a window of rows)
    keeps its own. A frame without the inputs, and a game that keeps ESPN's posted scores, is returned as it is.
    Expects the frame in the repaired order.
    """
    if not set(_RESCORE_INPUTS).issubset(df.columns):
        return df
    # rows that come back in another order than the frame's own (a placed frame returned to array order)
    df = df.with_columns((_own_order().diff().over(_GAME) < 0).any().over(_GAME).alias("__reordered"))
    moved = pl.col("order_source").is_in([SOURCE_REPAIRED, SOURCE_V3]) | (pl.col("__reordered") == True)
    redo = (pl.col("score_source") == "rebuilt") & moved
    tick = (_GAME, "__tick")
    exprs = []
    for side in ("home", "away"):
        score = pl.col(f"{side}_score")
        pts = pl.when(pl.col("team_id") == pl.col(f"{side}_team_id")).then(scoring_points()).otherwise(0)
        # the score entering the tick: a rebuilt score is a running sum, so its lowest value before a row's
        # points is the entering score whatever order the rows arrived in
        entering = (score - pts).min().over(*tick)
        exprs.append(
            pl.when(redo)
            .then(entering + pts.cum_sum().over(*tick))
            .otherwise(score)
            .cast(df.schema[f"{side}_score"])
            .alias(f"{side}_score")
        )
    return df.with_columns(exprs).drop("__reordered")


def _sort_keys(df: pl.DataFrame, allowed: pl.Expr) -> pl.DataFrame:
    """Add ``__key`` (the repaired sort key within the game) and ``order_repair`` from the ``_detect`` flags.

    ``allowed`` (from :func:`_game_filter`) limits both repairs to the chosen games.
    """
    df = df.with_columns((pl.col("__r1") & allowed).alias("__r1"), (pl.col("__r2") & allowed).alias("__r2"))
    # R1: the field goal's sort key goes just before the trip's first row
    r1 = (
        df.filter(pl.col("__r1") == True)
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
        pl.when(pl.col("__r2") == True).then(pl.col("__k2")).otherwise(pl.col("__k1")).alias("__key"),
        pl.when(pl.col("__r2") == True).then(pl.lit(REPAIR_PUTBACK)).otherwise(pl.col("__moved")).alias("order_repair"),
    )


def _sort_in_play_order(pbp: pl.DataFrame) -> pl.DataFrame:
    """Sort a pbp frame by ``game_id`` and play order, for code that scores or reads plays in sequence.

    The play order is ``order_index`` (the repaired event order the ESPN basketball builders write with
    ``order_repairs=True`` or ``v3_placement=True``) for a game whose every row carries a distinct one, and
    ``game_play_number`` (ESPN's array position) for any other game, including every game of a frame without
    an ``order_index`` column, which sorts exactly as ``pbp.sort("game_id", "game_play_number")``. A partial
    or duplicated index cannot order the rest of its game, so that game keeps the array order. No value
    changes, only the row order, so ``game_play_number`` stays ESPN's sequence.

    Args:
        pbp: A pbp frame with ``game_id`` and ``game_play_number``, and optionally ``order_index``.

    Returns:
        The same rows and columns, sorted.
    """
    if "order_index" not in pbp.columns:
        return pbp.sort("game_id", "game_play_number", maintain_order=True)
    dtype = pbp.schema["order_index"]
    idx = pl.col("order_index")
    if dtype.base_type() in (pl.Categorical, pl.Enum):  # cannot cast straight to an integer
        idx = idx.cast(pl.String)
    idx = idx.cast(pl.Int64, strict=False)
    usable = (idx.null_count() == 0) & (idx.n_unique() == pl.len())
    key = pl.when(usable.over("game_id")).then(idx)
    # sort on the expression: a temporary column could overwrite an input column of the same name
    return pbp.sort(
        [pl.col("game_id"), key, pl.col("game_play_number")], nulls_last=[False, True, False], maintain_order=True
    )
