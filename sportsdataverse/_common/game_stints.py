"""Game stints and in-game units (BB-D32): the shared core behind ``{lg}_game_stints``, ``{lg}_game_units`` and ``{lg}_game_on_off``.

Three per-game tables, each on the BB-D6 crediting rule (:mod:`sportsdataverse._common.game_impact`):
points go to the lineup at the scoring action, a free throw to the lineup at the game's most recent
foul, the clock to the lineup at each action, and a possession to the lineup on the floor when it
starts.

* **Stints** (:func:`game_stints`): one row per stretch a player spent on the floor, in game order.
  A stint is a run of consecutive actions of one period with the player in his side's lineup, so a
  substitution or a period end closes it. It carries the period, the period clock when he came on
  (``clock_in``) and went off (``clock_out``), the clock, points for and against and the
  possessions in between. The stint rows (:func:`stint_row_schema`) are the impact action rows in
  game order with ``period``, ``clock`` and ``order``; a free throw's points sit on the foul's row
  (:func:`credit_free_throws_to_foul_row`), which is on the lineup at the foul, so a free throw
  after a substitution neither breaks a stint nor opens a new one. A possession is counted on the
  action that starts it, on that action's lineup.
* **Units** (:func:`game_units`): every 1- to 5-man set of teammates that shared the floor in the
  game, with minutes, possessions, +/-, ORtg/DRtg/net, the four factors and the shot zones for and
  against. A unit is summed over every stretch its players were all on the floor, whoever the rest
  were: the five-man rows are :func:`~sportsdataverse._common.game_impact.game_lineups_used` and the
  one-man rows :func:`~sportsdataverse._common.game_impact.game_player_impact`. The counts behind
  the four factors and zones are the BB-D4 count rows
  (:func:`~sportsdataverse._common.lineup_seasons.lineup_count_schema`, with the zones).
* **On/off** (:func:`game_on_off`): per player and game, the team with him on the floor (``_on``)
  and the rest of its game (``_off``). ``<total>_on + <total>_off`` is the team's game total.
* **Player box** (:func:`game_player_box_splits`, and the counts on :func:`game_stints`): each player's
  own box counts (:data:`BOX_COUNTS`) from the play-by-play, one box event row
  (:func:`box_event_schema`) per action he is credited on. :func:`game_player_box_splits` sums them per
  player and game whole (``all``), per period (``period``: with his minutes and whether he was on the
  floor at the period's last action) and with garbage time split out (``garbage``: each action's
  ``is_garbage_time``, the flag the situational splits read). The stint counts are the events of the
  actions inside the stint, so an event the source credits to a player its lineup has off the floor
  is in no stint (it stays in his ``all`` and ``period`` rows).

Per team and game, every sum over its players' stints is five times the team's: ``seconds``,
``pts``, ``opp_pts`` and ``plus_minus`` (five times the final margin), and ``poss`` / ``opp_poss``.
A stretch whose source lineup lists fewer than five players breaks that identity, as in BB-D6. There
are no ranks or percentiles: one game is not a cohort. The rates carry ``<m>_n``, their own
denominator.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

from itertools import combinations

import polars as pl

from sportsdataverse._common.game_impact import AWAY_SLOTS, HOME_SLOTS, _at_last_foul, _sides, impact_row_schema
from sportsdataverse._common.league_context import attach_sample_sizes
from sportsdataverse._common.lineup_seasons import _RATED, _ZONE_RATED, COUNTS, ZONE_COUNTS, _rates
from sportsdataverse._common.player_on_off import _RATINGS, _SIDE_COLS, _n_expr, _side_rates

__all__ = [
    "BOX_COUNTS",
    "UNIT_SIZES",
    "box_event_schema",
    "credit_free_throws_to_foul_row",
    "game_on_off",
    "game_on_off_schema",
    "game_player_box_splits",
    "game_player_box_splits_schema",
    "game_stints",
    "game_stints_schema",
    "game_units",
    "game_units_schema",
    "matchup_stints",
    "matchup_stints_schema",
    "stint_row_schema",
]

#: A player's box counts, in output order: ``reb`` is ``oreb + dreb``, the rest are summed events.
BOX_COUNTS: tuple[str, ...] = (
    "points", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta", "oreb", "dreb", "reb", "ast", "stl", "blk", "tov", "pf",
)  # fmt: skip
_EVENT_COUNTS = tuple(c for c in BOX_COUNTS if c != "reb")
#: The unit sizes :func:`game_units` carries.
UNIT_SIZES: tuple[int, ...] = (1, 2, 3, 4, 5)
_SLOTS = HOME_SLOTS + AWAY_SLOTS
_KEYS = ("season", "game_id", "team_id", "opp_team_id")
_TOTALS = ("seconds", "poss", "opp_poss", "pts", "opp_pts")
_NAMES = COUNTS + ZONE_COUNTS
_KEY_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Utf8(),
    "team_id": pl.Int64(),
    "opp_team_id": pl.Int64(),
}
_RATES = {**_RATED, **_ZONE_RATED}
_KEY_SCHEMA_NO_OPP = {k: t for k, t in _KEY_SCHEMA.items() if k != "opp_team_id"}
_BOX_SCHEMA: dict[str, pl.DataType] = dict.fromkeys(BOX_COUNTS, pl.Int64())


def stint_row_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """The stint-row frame :func:`game_stints` reads: impact action rows plus their place in the game.

    ``period``; ``clock``, the period clock left after the action (seconds); ``order``, the action's
    position in the game (unique within it); ``is_garbage_time``, the action's garbage-time flag
    (null when the source has none). The action ran from ``clock + seconds`` down to ``clock``.
    ``ft_foul_order``, on a free throw, the ``order`` of the foul row its points were credited to
    (:func:`credit_free_throws_to_foul_row`), null on every other row: :func:`game_stints` puts
    the shooter's own box counts on that row's lineup too, so a substitution recorded between the
    foul and the free throw (mid- or post-free-throw) cannot take them off his stint.
    """
    return {
        **impact_row_schema(player_dtype),
        "period": pl.Int64(),
        "clock": pl.Float64(),
        "order": pl.Int64(),
        "is_garbage_time": pl.Boolean(),
        "ft_foul_order": pl.Int64(),
    }


def box_event_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """One player's box counts on one action: the frame :func:`game_player_box_splits` reads.

    ``order`` is the action's stint-row ``order``; the counts are :data:`BOX_COUNTS` less ``reb``.
    A player may have several rows on one action (a made shot and, from a teammate, its assist).
    """
    return {
        **_KEY_SCHEMA_NO_OPP,
        "player_id": player_dtype,
        "order": pl.Int64(),
        **dict.fromkeys(_EVENT_COUNTS, pl.Int64()),
    }


def game_stints_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`game_stints` for a league whose player ids are ``player_dtype``."""
    return {
        **_KEY_SCHEMA,
        "player_id": player_dtype,
        "stint_number": pl.Int64(),
        "period": pl.Int64(),
        "clock_in": pl.Float64(),
        "clock_out": pl.Float64(),
        "seconds": pl.Float64(),
        "minutes": pl.Float64(),
        "poss": pl.Int64(),
        "opp_poss": pl.Int64(),
        "pts": pl.Int64(),
        "opp_pts": pl.Int64(),
        "plus_minus": pl.Int64(),
        **_BOX_SCHEMA,
    }


def game_player_box_splits_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`game_player_box_splits` for a league whose player ids are ``player_dtype``."""
    return {
        **_KEY_SCHEMA_NO_OPP,
        "player_id": player_dtype,
        "family": pl.Utf8(),
        "split": pl.Utf8(),
        "period": pl.Int64(),
        "seconds": pl.Float64(),
        "minutes": pl.Float64(),
        **_BOX_SCHEMA,
        "on_floor_at_end": pl.Boolean(),
    }


def game_units_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`game_units` for a league whose player ids are ``player_dtype``."""
    return {
        **_KEY_SCHEMA,
        "n_players": pl.Int64(),
        "lineup_id": pl.Utf8(),
        **{f"player_{i}": player_dtype for i in range(1, 6)},
        "minutes": pl.Float64(),
        "seconds": pl.Float64(),
        "poss": pl.Int64(),
        "opp_poss": pl.Int64(),
        "pts": pl.Int64(),
        "opp_pts": pl.Int64(),
        "plus_minus": pl.Int64(),
        **dict.fromkeys(_RATES, pl.Float64()),
        **{f"{m}_n": pl.Int64() for m in _RATES},
    }


def matchup_stints_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`matchup_stints` for a league whose player ids are ``player_dtype``.

    Args:
        player_dtype: The league's player id dtype (String for college, Int64 for the NBA / WNBA).

    Returns:
        The column-name to dtype mapping, in output order.
    """
    return {
        "season": pl.Int64(),
        "game_id": pl.Utf8(),
        "home_team_id": pl.Int64(),
        "away_team_id": pl.Int64(),
        "stint_number": pl.Int64(),
        "period": pl.Int64(),
        "clock_in": pl.Float64(),
        "clock_out": pl.Float64(),
        "seconds": pl.Float64(),
        "minutes": pl.Float64(),
        **{f"home_player_{i}": player_dtype for i in range(1, 6)},
        **{f"away_player_{i}": player_dtype for i in range(1, 6)},
        "home_pts": pl.Int64(),
        "away_pts": pl.Int64(),
        "home_poss": pl.Int64(),
        "away_poss": pl.Int64(),
        "n_actions": pl.Int64(),
    }


def game_on_off_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`game_on_off` for a league whose player ids are ``player_dtype``."""
    return {
        **_KEY_SCHEMA,
        "player_id": player_dtype,
        **{f"{c}_{s}": t for s in ("on", "off") for c, t in _SIDE_COLS.items()},
        **{f"{r}_diff": pl.Float64() for r in _RATINGS},
        **{f"{r}_{s}_n": pl.Int64() for s in ("on", "off", "diff") for r in _RATINGS},
    }


def credit_free_throws_to_foul_row(
    actions: pl.DataFrame,
    *,
    is_free_throw: pl.Expr,
    is_foul: pl.Expr,
    game: str = "game_id",
    order: str | None = None,
    period: str | None = None,
    clock: str | None = None,
    clock_ran: pl.Expr | None = None,
) -> pl.DataFrame:
    """Move each free throw's points onto the game's most recent foul row.

    The time-axis twin of :func:`~sportsdataverse._common.game_impact.credit_free_throws_to_foul_lineup`:
    the points land on the same lineup (the one at the foul), but every row keeps its own lineup and
    clock, so the on-floor sequence is the source's. A free throw with no earlier foul in the game
    (with ``period``: no foul of its own, see the twin) keeps its points.

    Args:
        actions: Action rows with ``home_pts`` / ``away_pts``, sorted in game order.
        is_free_throw: True on a free-throw action.
        is_foul: True on a foul action.
        game: The game key column.
        order: The action-order column. When given, the output also has ``ft_foul_order``: on a free
            throw whose points moved, the foul row's ``order`` (null on every other row), so the
            shooter's own box counts can follow the points onto the lineup at the foul.
        period: The period column: a foul from an earlier period is not the free throw's once clock
            has run in its period (the twin's rule). None keeps the game-wide rule.
        clock: With ``period``, the clock-reading column: a free throw whose shooting foul is logged
            after it at the same reading takes that foul (the twin's rule).
        clock_ran: With ``period``, True on a row once clock has run in its period (the twin's
            argument). None derives it from ``seconds``.

    Returns:
        ``actions`` with the same rows in the same order and the free-throw points moved
        (plus ``ft_foul_order`` when ``order`` is given).
    """
    marked = actions.with_columns(pl.int_range(pl.len()).over(game).alias("_i")).with_columns(
        _at_last_foul(pl.col("_i"), is_foul, game=game, period=period, clock=clock, clock_ran=clock_ran).alias("_f")
    )
    moving = is_free_throw.fill_null(False) & pl.col("_f").is_not_null()
    if order is not None:
        marked = marked.with_columns(
            pl.when(moving)
            .then(_at_last_foul(pl.col(order), is_foul, game=game, period=period, clock=clock, clock_ran=clock_ran))
            .cast(pl.Int64)
            .alias("ft_foul_order")
        )
    moved = (
        marked.filter(moving)
        .group_by(game, "_f")
        .agg(pl.col("home_pts").sum().alias("_home"), pl.col("away_pts").sum().alias("_away"))
        .rename({"_f": "_i"})
    )
    kept = marked.with_columns(
        pl.when(moving).then(pl.col(c) * 0).otherwise(pl.col(c)).alias(c) for c in ("home_pts", "away_pts")
    )
    return (
        kept.join(moved, on=[game, "_i"], how="left", validate="1:1", maintain_order="left")
        .with_columns((pl.col(s) + pl.col(f"_{s[:4]}").fill_null(0)).alias(s) for s in ("home_pts", "away_pts"))
        .drop("_i", "_f", "_home", "_away")
    )


def _box_by_stint(events: pl.DataFrame, ordered: pl.DataFrame, stint_of: pl.DataFrame) -> pl.DataFrame:
    """Each player's box counts per stint (:func:`game_stints`).

    An event sits on its action's run (``_seq``) and is in the stint of his that holds that run. A
    free throw sits on its foul's run first (where its points are, ``ft_foul_order``: already null
    when the foul is not the free throw's own), when the shooter is on it.
    """
    player = ["season", "game_id", "team_id", "player_id"]
    seq = ordered.select("game_id", "order", "_seq")
    return (
        events.join(ordered.select("game_id", "order", "_seq", "ft_foul_order"), on=["game_id", "order"], how="inner")
        .join(
            seq.rename({"order": "ft_foul_order", "_seq": "_foul_seq"}),
            on=["game_id", "ft_foul_order"],
            how="left",
            validate="m:1",
        )
        .join(
            stint_of.rename({"_seq": "_foul_seq", "stint_number": "_at_foul"}),
            on=[*player, "_foul_seq"],
            how="left",
            validate="m:1",
        )
        .join(stint_of, on=[*player, "_seq"], how="left", validate="m:1")
        .with_columns(pl.coalesce("_at_foul", "stint_number").alias("stint_number"))
        .drop_nulls("stint_number")
        .group_by([*player, "stint_number"])
        .agg(pl.col(_EVENT_COUNTS).sum())
    )


def game_stints(rows: pl.DataFrame, *, player_dtype: pl.DataType, events: pl.DataFrame | None = None) -> pl.DataFrame:
    """Per player and game, each stint on the floor: period, clock in and out, points, possessions and box.

    Args:
        rows: Stint rows (:func:`stint_row_schema`), free-throw points already on the foul row.
        player_dtype: The league's player id dtype.
        events: Box event rows (:func:`box_event_schema`) of the same games, or None.

    Returns:
        One row per ``(season, game_id, team_id, player_id, stint_number)`` in
        :func:`game_stints_schema`, ``stint_number`` counting from 1 in game order. ``clock_in`` /
        ``clock_out`` are the period clock (seconds left) when the stint began and ended. The
        :data:`BOX_COUNTS` are the player's own events on the stint's actions (0 when he has none;
        null on every row when ``events`` is None). A free throw's counts follow its points onto
        the lineup at the foul (the row's ``ft_foul_order``) when the
        shooter is on it, so a
        substitution between the foul and the free throw does not drop them; otherwise (a
        replacement or technical shooter who came on after the foul) they stay on the free throw's
        own lineup. An event whose player neither lineup lists is not in any stint. A player whose
        side has no team id (a non-D1 college opponent) gets no row. Sorted by game, team, player
        and stint.

    Raises:
        KeyError: If ``events`` is missing a :func:`box_event_schema` column.
    """
    schema = game_stints_schema(player_dtype)
    if events is not None:
        events = _box_events(events, player_dtype)
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    # Collapse each run of consecutive actions with the same ten players (within a period) to one
    # row first: a stint is a run of runs, and a game has ~10x fewer runs than actions.
    if "ft_foul_order" not in rows.columns:  # rows built before the column existed: own lineup only
        rows = rows.with_columns(pl.lit(None, dtype=pl.Int64).alias("ft_foul_order"))
    ordered = rows.select(
        "season", "game_id", "home_team_id", "away_team_id", *_SLOTS, "period", "order",
        "clock", "seconds", "home_pts", "away_pts", "home_poss", "away_poss", "ft_foul_order",
    ).sort("game_id", "order")  # fmt: skip
    changed = pl.any_horizontal([pl.col(c).ne_missing(pl.col(c).shift(1)) for c in (*_SLOTS, "period")]) | pl.col(
        "game_id"
    ).ne_missing(pl.col("game_id").shift(1))
    ordered = ordered.with_columns(changed.cast(pl.Int64).cum_sum().alias("_seq"))
    runs = ordered.group_by("_seq", maintain_order=True).agg(
        *[pl.col(c).first() for c in ("season", "game_id", "home_team_id", "away_team_id", *_SLOTS, "period")],
        (pl.col("clock") + pl.col("seconds")).first().alias("clock_in"),
        pl.col("clock").last().alias("clock_out"),
        pl.col("seconds", "home_pts", "away_pts", "home_poss", "away_poss").sum(),
    )
    sides = pl.concat(
        [
            runs.select(
                "season",
                "game_id",
                pl.col(f"{us}_team_id").alias("team_id"),
                pl.col(f"{them}_team_id").alias("opp_team_id"),
                pl.concat_list(slots).list.drop_nulls().list.unique().alias("player_id"),
                "_seq",
                "period",
                "clock_in",
                "clock_out",
                "seconds",
                pl.col(f"{us}_poss").alias("poss"),
                pl.col(f"{them}_poss").alias("opp_poss"),
                pl.col(f"{us}_pts").alias("pts"),
                pl.col(f"{them}_pts").alias("opp_pts"),
            )
            for us, them, slots in (("home", "away", HOME_SLOTS), ("away", "home", AWAY_SLOTS))
        ]
    ).filter(pl.col("team_id").is_not_null())
    player = ["season", "game_id", "team_id", "player_id"]
    on = sides.explode("player_id").drop_nulls("player_id").sort([*player, "_seq"])
    # A new stint when the player missed a run (he was off) or the period turned.
    new = (pl.col("_seq").diff().over(player) != 1) | (pl.col("period").diff().over(player) != 0)
    on = on.with_columns(new.fill_null(True).cast(pl.Int64).cum_sum().over(player).alias("stint_number"))
    out = (
        on.group_by([*player, "stint_number"], maintain_order=True)
        .agg(
            pl.col("opp_team_id").first(),
            pl.col("period").first(),
            pl.col("clock_in").first(),
            pl.col("clock_out").last(),
            *[pl.col(c).sum() for c in _TOTALS],
        )
        .with_columns(
            # float clock sums depend on the summation order; rounding keeps rebuilds identical
            pl.col("seconds").round(6),
            (pl.col("seconds") / 60).round(6).alias("minutes"),
            (pl.col("pts") - pl.col("opp_pts")).alias("plus_minus"),
        )
    )
    if events is not None:
        box = _box_by_stint(events, ordered, on.select(*player, "_seq", "stint_number"))
        out = out.join(box, on=[*player, "stint_number"], how="left", validate="1:1", maintain_order="left")
        out = out.with_columns(pl.col(_EVENT_COUNTS).fill_null(0)).with_columns(_reb())
    else:
        out = out.with_columns(pl.lit(None, dtype=pl.Int64).alias(c) for c in BOX_COUNTS)
    return out.select(list(schema)).cast(schema).sort([*player, "stint_number"])


def _reb() -> pl.Expr:
    return (pl.col("oreb") + pl.col("dreb")).alias("reb")


def _box_events(events: pl.DataFrame, player_dtype: pl.DataType) -> pl.DataFrame:
    """``events`` checked and cast to :func:`box_event_schema` (the join keys' dtypes fixed here)."""
    schema = box_event_schema(player_dtype)
    missing = sorted(set(schema) - set(events.columns))
    if missing:
        raise KeyError(f"events missing columns: {missing}")
    return events.select(list(schema)).cast(schema)


def _on_floor(rows: pl.DataFrame, by: list[str]) -> pl.DataFrame:
    """Per player and ``by`` label: seconds on the floor (an action's clock goes to its lineup)."""
    keys = ["season", "game_id", "home_team_id", "away_team_id", *_SLOTS, *by]
    stretches = rows.group_by(keys).agg(pl.col("seconds").sum())
    sides = pl.concat(
        [
            stretches.select(
                "season",
                "game_id",
                pl.col(f"{us}_team_id").alias("team_id"),
                pl.concat_list(slots).list.drop_nulls().list.unique().alias("player_id"),
                *by,
                "seconds",
            )
            for us, slots in (("home", HOME_SLOTS), ("away", AWAY_SLOTS))
        ]
    )
    return (
        sides.filter(pl.col("team_id").is_not_null())
        .explode("player_id")
        .drop_nulls("player_id")
        .group_by(["season", "game_id", "team_id", "player_id", *by])
        .agg(pl.col("seconds").sum())
    )


def game_player_box_splits(rows: pl.DataFrame, events: pl.DataFrame, *, player_dtype: pl.DataType) -> pl.DataFrame:
    """Per player and game: his box and minutes whole, per period and with garbage time split out.

    Args:
        rows: Stint rows (:func:`stint_row_schema`) of the games, every action.
        events: Box event rows (:func:`box_event_schema`); an event whose ``order`` is not an action
            of ``rows`` is dropped.
        player_dtype: The league's player id dtype.

    Returns:
        Rows in :func:`game_player_box_splits_schema`, per ``(season, game_id, team_id, player_id)``:

        * ``family="all"``, ``split="all"``: the game;
        * ``family="period"``, ``split="p<period>"`` (``period`` set; periods past regulation are
          the overtimes, so an NBA game's first is ``p5``), one row per period he was on the floor
          or had an event in, with ``on_floor_at_end`` (in his side's lineup at the period's last
          action);
        * ``family="garbage"``, ``split`` ``garbage_time`` and ``not_garbage_time``: both rows for
          every player-game, by each action's ``is_garbage_time`` (an action with a null flag is in
          neither, so the two then fall short of ``all``).

        ``period`` and ``on_floor_at_end`` are null outside the ``period`` family. A player gets
        rows when he was on the floor or has an event; seconds come from the stint rows, the
        :data:`BOX_COUNTS` from the events, so the period rows (and, with every flag set, the two
        garbage rows) add up to the ``all`` row. Sorted by game, team, player, family and split.

    Raises:
        KeyError: If ``events`` is missing a :func:`box_event_schema` column.
    """
    schema = game_player_box_splits_schema(player_dtype)
    events = _box_events(events, player_dtype)
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    player = ["season", "game_id", "team_id", "player_id"]
    labels = rows.select("game_id", "order", "period", "is_garbage_time")
    ev = events.join(labels, on=["game_id", "order"], how="inner", validate="m:1")

    def part(by: list[str]) -> pl.DataFrame:
        box = ev.group_by([*player, *by]).agg(pl.col(_EVENT_COUNTS).sum())
        return _on_floor(rows, by).join(box, on=[*player, *by], how="full", coalesce=True, nulls_equal=True)

    whole = part([]).with_columns(family=pl.lit("all"), split=pl.lit("all"))
    last = rows.sort("game_id", "order").group_by("game_id", "period").agg(pl.all().last())
    at_end = _on_floor(last.with_columns(on_floor_at_end=pl.lit(True)), ["period", "on_floor_at_end"])
    periods = (
        part(["period"])
        .join(at_end.drop("seconds"), on=[*player, "period"], how="left", validate="1:1")
        .with_columns(
            pl.col("on_floor_at_end").fill_null(False), family=pl.lit("period"), split=pl.format("p{}", "period")
        )
    )
    flagged = part(["is_garbage_time"]).drop_nulls("is_garbage_time")
    garbage = (
        whole.select(player)
        .join(pl.DataFrame({"is_garbage_time": [True, False]}), how="cross")
        .join(flagged, on=[*player, "is_garbage_time"], how="left", validate="1:1")
        .with_columns(
            family=pl.lit("garbage"),
            split=pl.when("is_garbage_time").then(pl.lit("garbage_time")).otherwise(pl.lit("not_garbage_time")),
        )
        .drop("is_garbage_time")
    )
    out = pl.concat([whole, periods, garbage], how="diagonal_relaxed").with_columns(
        pl.col("seconds").fill_null(0.0).round(6), pl.col(_EVENT_COUNTS).fill_null(0)
    )
    out = out.with_columns((pl.col("seconds") / 60).round(6).alias("minutes"), _reb())
    family = pl.col("family").replace_strict({"all": 0, "period": 1, "garbage": 2}, return_dtype=pl.Int64)
    return out.sort([*player, family, "period", "split"], nulls_last=True).select(list(schema)).cast(schema)


def _unit_sides(rows: pl.DataFrame, counts: pl.DataFrame) -> pl.DataFrame:
    """Each team's on-floor set per game (a sorted player list) with its totals and o_/d_ counts."""
    value = [*_TOTALS[:1], "home_pts", "away_pts", "home_poss", "away_poss"]
    value += [f"{s}_{c}" for s in ("home", "away") for c in _NAMES]
    keys = ["season", "game_id", "home_team_id", "away_team_id", *_SLOTS]
    both = pl.concat([rows.select(*keys, *value[:5]), counts.select(*keys, *value[5:])], how="diagonal")
    stints = both.group_by(keys).agg(pl.col(value).fill_null(0).sum())
    sides = pl.concat(
        [
            stints.select(
                "season",
                "game_id",
                pl.col(f"{us}_team_id").alias("team_id"),
                pl.col(f"{them}_team_id").alias("opp_team_id"),
                pl.concat_list(slots).list.drop_nulls().list.unique().list.sort().alias("players"),
                "seconds",
                pl.col(f"{us}_poss").alias("poss"),
                pl.col(f"{them}_poss").alias("opp_poss"),
                pl.col(f"{us}_pts").alias("pts"),
                pl.col(f"{them}_pts").alias("opp_pts"),
                *[pl.col(f"{us}_{c}").alias(f"o_{c}") for c in _NAMES],
                *[pl.col(f"{them}_{c}").alias(f"d_{c}") for c in _NAMES],
            )
            for us, them, slots in (("home", "away", HOME_SLOTS), ("away", "home", AWAY_SLOTS))
        ]
    ).filter(pl.col("team_id").is_not_null())
    # One row per distinct on-floor set: the opponent's lineup no longer splits it.
    return sides.group_by([*_KEYS, "players"]).agg(pl.exclude("players").sum())


def game_units(rows: pl.DataFrame, counts: pl.DataFrame, *, player_dtype: pl.DataType) -> pl.DataFrame:
    """Per 1- to 5-man unit and game: minutes, possessions, ratings, four factors and shot zones.

    Args:
        rows: Impact rows (:func:`~sportsdataverse._common.game_impact.impact_row_schema`).
        counts: Count rows in :func:`~sportsdataverse._common.lineup_seasons.lineup_count_schema`
            with the zones. Only the games in ``rows`` are read.
        player_dtype: The league's player id dtype.

    Returns:
        One row per ``(season, game_id, team_id, n_players, lineup_id)`` in
        :func:`game_units_schema`. ``lineup_id`` is the unit's player ids sorted and joined with
        ``-``; ``player_1..5`` are those ids in that order (null past ``n_players``). The rates are
        fractions (null on a 0 denominator), ratings per 100 possessions. Sorted by game, team,
        unit size and minutes (most first).

    Raises:
        KeyError: If ``counts`` is missing a count column.
    """
    schema = game_units_schema(player_dtype)
    missing = sorted({f"{s}_{c}" for s in ("home", "away") for c in _NAMES} - set(counts.columns))
    if missing:
        raise KeyError(f"counts missing columns: {missing}")
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    counts = counts.join(rows.select("season", "game_id").unique(), on=["season", "game_id"], how="semi")
    sides = _unit_sides(rows, counts)
    value_cols = [c for c in sides.columns if c not in (*_KEYS, "players")]
    parts = []
    for k in UNIT_SIZES:
        # ponytail: one frame per size; a set of five has C(5, k) subsets. A set with fewer known
        # players only gives the subsets of the players it has.
        subsets = [
            sides.filter(pl.col("players").list.len() > max(idx)).select(
                *_KEYS,
                pl.lit(k, dtype=pl.Int64).alias("n_players"),
                pl.concat_list([pl.col("players").list.get(i) for i in idx]).alias("unit"),
                *value_cols,
            )
            for idx in combinations(range(5), k)  # the set is sorted, so each subset stays sorted
        ]
        stacked = pl.concat(subsets)
        parts.append(
            stacked.with_columns(pl.col("unit").cast(pl.List(pl.Utf8)).list.join("-").alias("lineup_id"))
            .group_by([*_KEYS, "n_players", "lineup_id"])
            .agg(pl.col("unit").first(), *[pl.col(c).sum() for c in value_cols])
        )
    units = pl.concat(parts).with_columns(
        pl.col("unit").list.get(i, null_on_oob=True).alias(f"player_{i + 1}") for i in range(5)
    )
    return (
        _rates(units, zones=True)
        .with_columns(pl.col("seconds").round(6))  # summation order, as minutes
        .pipe(attach_sample_sizes, {m: e for m, (e, _) in _RATES.items()})
        .select(list(schema))
        .cast(schema)
        .sort(
            ["season", "game_id", "team_id", "n_players", "minutes", "lineup_id"],
            descending=[False, False, False, False, True, False],
        )
    )


def _stint_of_run(runs: pl.DataFrame, game: list[str]) -> pl.DataFrame:
    """(``*game``, ``__run``, ``__stint``): the matchup stint each run of the same ten players belongs to."""
    # A multi-player substitution is logged as one action per player at the same clock, so each half-made lineup
    # is a run of 0 seconds: it folds into the next run of the period with time on it (the previous one when it
    # ends the period), points and possessions with it.
    timed = runs.group_by([*game, "__run"]).agg(
        pl.col("period", "__home", "__away").first(), (pl.col("seconds").sum().round(6) > 0).alias("__t")
    )
    # Once the 0-second runs fold away, a lineup that changed and changed back at one clock (L, L' at 0 s, L) leaves
    # two timed runs of the same ten players side by side: they are one stint, named by the first.
    lead = (
        timed.filter(pl.col("__t"))
        .with_columns(
            pl.any_horizontal(
                pl.col(c).ne_missing(pl.col(c).shift(1).over(game, order_by="__run"))
                for c in ("period", "__home", "__away")
            ).alias("__new")
        )
        .with_columns(
            pl.when(pl.col("__new")).then(pl.col("__run")).forward_fill().over(game, order_by="__run").alias("__lead")
        )
    )
    timed = timed.join(lead.select(*game, "__run", "__lead"), on=[*game, "__run"], how="left")
    target = pl.when(pl.col("__t")).then(pl.col("__lead"))
    timed = timed.with_columns(
        pl.coalesce(
            target.backward_fill().over([*game, "period"], order_by="__run"),
            target.forward_fill().over([*game, "period"], order_by="__run"),
            pl.col("__run"),
        ).alias("__stint")
    )
    return timed.select(*game, "__run", "__stint")


def matchup_stints(rows: pl.DataFrame, *, player_dtype: pl.DataType) -> pl.DataFrame:
    """Per game, each stretch with the same ten players on the floor: clock, seconds, points and possessions.

    A matchup stint is a run of consecutive stint rows (in ``order``) of one period with the same home and
    the same away on-floor set (a player listed twice counts once). Each row's action ran from
    ``clock + seconds`` down to ``clock``, so the stints of a period cover its clock exactly: their ``seconds``
    sum to the period's length. A run with no time on it, the half-made lineups of a substitution logged one
    player at a time at one clock (a fifth of NBA stints before folding), folds into the next run of its period
    with time on it, or the previous one when it ends the period. Two timed runs of the same ten players that
    meet once a 0-second run between them folds (a lineup changed and changed back at one clock) are one stint.
    A period whose rows all have 0 seconds keeps its 0-second runs as stints.

    Args:
        rows: Stint rows (:func:`stint_row_schema`), ``order`` unique within a game (with ties the result depends
            on the input's row order) and ``seconds`` never null.
        player_dtype: The league's player id dtype.

    Returns:
        One row per ``(season, game_id, stint_number)`` in :func:`matchup_stints_schema`, ``stint_number``
        counting from 1 in game order. ``clock_in`` / ``clock_out`` are the period clock (seconds left) when
        the stint began and ended; ``home_player_1..5`` / ``away_player_1..5`` are each side's set, sorted (null
        at the end where a side has fewer than five known players); points are each side's in the stint and
        possessions those started in it; ``n_actions`` counts its stint rows. Sorted by game and stint.

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``rows`` lacks a :func:`stint_row_schema` column.

    Example:
        Quick start::

            from sportsdataverse._common.game_stints import matchup_stints
            from sportsdataverse.nba.nba_game_stints import nba_stint_rows
            rows = nba_stint_rows(pbp, game_lineups, possessions, schedule)
            stints = matchup_stints(rows, player_dtype=pl.Int64())
    """
    schema = matchup_stints_schema(player_dtype)
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    sides = [
        pl.concat_list(slots).list.drop_nulls().list.unique().list.sort().alias(name)
        for name, slots in (("__home", HOME_SLOTS), ("__away", AWAY_SLOTS))
    ]
    game = ["season", "game_id"]
    ordered = rows.sort([*game, "order"]).with_columns(*sides)
    changed = (
        (pl.col("period") != pl.col("period").shift(1))
        | (pl.col("__home") != pl.col("__home").shift(1))
        | (pl.col("__away") != pl.col("__away").shift(1))
    ).fill_null(True)
    runs = ordered.with_columns(changed.cast(pl.Int64).cum_sum().over(game).alias("__run"))
    runs = runs.join(_stint_of_run(runs, game), on=[*game, "__run"])
    own = pl.col("__run") == pl.col("__stint")  # the first timed run of the stint, whose ten players name it
    stints = (
        runs.sort([*game, "order"])
        .group_by([*game, "__stint"], maintain_order=True)
        .agg(
            pl.col("home_team_id", "away_team_id", "period").first(),
            pl.col("__home").filter(own).first(),
            pl.col("__away").filter(own).first(),
            (pl.col("clock") + pl.col("seconds")).first().alias("clock_in"),
            pl.col("clock").last().alias("clock_out"),
            pl.col("seconds").sum(),
            pl.col("home_pts", "away_pts", "home_poss", "away_poss").sum(),
            pl.len().cast(pl.Int64).alias("n_actions"),
        )
        .with_columns(pl.col("__stint").rank("dense").over(game).cast(pl.Int64).alias("stint_number"))
    )
    # Clocks from the period's start and the seconds before: the stints tile the period even if a builder gave a
    # period's last row a clock above 0 with the rest of the period in its seconds.
    period = [*game, "period"]
    before = pl.col("seconds").cum_sum().over(period, order_by="stint_number") - pl.col("seconds")
    start = pl.col("clock_in").first().over(period, order_by="stint_number")
    stints = stints.with_columns((start - before).alias("clock_in")).with_columns(
        (pl.col("clock_in") - pl.col("seconds")).alias("clock_out")
    )
    return (
        stints.with_columns(
            pl.col("clock_in").round(6),
            pl.col("clock_out").round(6),
            pl.col("seconds").round(6),
            (pl.col("seconds") / 60).round(6).alias("minutes"),
            *[pl.col("__home").list.get(i, null_on_oob=True).alias(f"home_player_{i + 1}") for i in range(5)],
            *[pl.col("__away").list.get(i, null_on_oob=True).alias(f"away_player_{i + 1}") for i in range(5)],
        )
        .select(list(schema))
        .cast(schema)
        .sort([*game, "stint_number"])
    )


def game_on_off(rows: pl.DataFrame, *, player_dtype: pl.DataType) -> pl.DataFrame:
    """Per player and game: the team with him on the floor and the rest of its game.

    Args:
        rows: Impact rows (:func:`~sportsdataverse._common.game_impact.impact_row_schema`).
        player_dtype: The league's player id dtype.

    Returns:
        One row per ``(season, game_id, team_id, player_id)`` in :func:`game_on_off_schema`: the
        ``_on`` and ``_off`` totals and ratings, ``<rating>_diff`` (on minus off; null when either
        side is) and every rating's ``_n`` (a difference's is its thinner side's). Sorted by game,
        team and minutes on (most first).
    """
    schema = game_on_off_schema(player_dtype)
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    sides = _sides(rows)
    sums = [pl.col(c).sum() for c in _TOTALS]
    team = sides.group_by(list(_KEYS)).agg(sums)
    on = (
        sides.explode("players")  # a stint with no known player is nobody's
        .drop_nulls("players")
        .group_by([*_KEYS, "players"])
        .agg(sums)
        .rename({"players": "player_id"})
    )
    if on.height == 0:
        return pl.DataFrame(schema=schema)
    out = on.rename({c: f"{c}_on" for c in _TOTALS}).join(
        team.rename({c: f"{c}_team" for c in _TOTALS}), on=list(_KEYS), how="left", validate="m:1", nulls_equal=True
    )
    out = out.with_columns((pl.col(f"{c}_team") - pl.col(f"{c}_on")).alias(f"{c}_off") for c in _TOTALS)
    out = _side_rates(_side_rates(out, "on"), "off").with_columns(
        (pl.col(f"{r}_on") - pl.col(f"{r}_off")).alias(f"{r}_diff") for r in _RATINGS
    )
    n = {f"{r}_{s}": _n_expr(r, s) for s in ("on", "off") for r in _RATINGS}
    n |= {f"{r}_diff": pl.min_horizontal(_n_expr(r, "on"), _n_expr(r, "off")) for r in _RATINGS}
    return (
        out.pipe(attach_sample_sizes, n)
        .select(list(schema))
        .cast(schema)
        .sort(
            ["season", "game_id", "team_id", "minutes_on", "player_id"], descending=[False, False, False, True, False]
        )
    )
