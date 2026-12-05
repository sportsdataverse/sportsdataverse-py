"""Game impact box (BB-D6): the shared core behind ``{lg}_game_player_impact`` and ``{lg}_game_lineups_used``.

Both tables are built from one frame of **impact rows** (:func:`impact_row_schema`), each carrying the
ten players on the floor (``home_1..5`` / ``away_1..5``) and what happened while they were there:

* **Action rows**, one per play-by-play action: the game clock that ran into the action
  (``seconds``) and the points each team scored on it (``home_pts`` / ``away_pts``).
* **Possession rows**, one per possession row of the possessions release: ``home_poss`` /
  ``away_poss`` is 1 for the side that had the ball.

Points and minutes come from the actions, possessions from the possessions table. A possession's
lineup is the one on the floor when it starts, but substitutions happen at dead balls inside a
possession (after a foul, a timeout, a violation), so the points of a possession often belong to a
lineup that came on halfway through it. Crediting the points to the action that scored them is what
makes the on-court +/- equal the official box score's.

**Free throws** take the lineup on the floor at the most recent foul
(:func:`credit_free_throws_to_foul_lineup`), the official scorer's rule: a player subbed in between
two free throws is not credited with them. On the 2025-26 NBA season this moves the share of
player-games whose +/- equals stats.nba.com's from 37% to 91%; the rest are on-court lineup errors in
the source (the possession engine infers most 2025-26 lineups from substitutions).

Definitions, per player (or five-man unit) and game:

* ``seconds`` / ``minutes`` -- game clock on the floor.
* ``poss`` / ``opp_poss`` -- offensive / defensive possessions on the floor.
* ``pts`` / ``opp_pts`` -- the team's / the opponent's points while on the floor.
* ``plus_minus`` -- ``pts - opp_pts``.
* ``off_rtg`` / ``def_rtg`` -- ``pts`` / ``opp_pts`` per 100 ``poss`` / ``opp_poss``; ``net_rtg`` is
  their difference. Null with no possessions.
* ``<m>_n`` -- the sample size (BB-D2 grammar): ``poss`` for ``off_rtg``, ``opp_poss`` for
  ``def_rtg``, both for ``net_rtg``.

So per team and game, every sum over its players is five times the team's: ``poss``, ``opp_poss``,
``pts``, ``opp_pts``, ``seconds`` and ``plus_minus`` (five times the final margin). A row that lists
the same player twice (a source glitch) counts that player once, so the identity can miss by the
glitched rows. There are no ranks or percentiles: one game is not a cohort.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

import polars as pl

__all__ = [
    "AWAY_SLOTS",
    "HOME_SLOTS",
    "credit_free_throws_to_foul_lineup",
    "game_lineups_used",
    "game_lineups_used_schema",
    "game_player_impact",
    "game_player_impact_schema",
    "games_with_possessions",
    "impact_row_schema",
    "lineup_totals_check",
    "lineup_totals_schema",
]

HOME_SLOTS = tuple(f"home_{i}" for i in range(1, 6))
AWAY_SLOTS = tuple(f"away_{i}" for i in range(1, 6))
_SLOTS = HOME_SLOTS + AWAY_SLOTS
_KEYS = ("season", "game_id", "team_id", "opp_team_id")
_SUMS = ("seconds", "poss", "opp_poss", "pts", "opp_pts")


def impact_row_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """The impact-row frame the two builders read; ``player_dtype`` is the league's player id dtype."""
    return {
        "season": pl.Int64(),
        "game_id": pl.Utf8(),
        "home_team_id": pl.Int64(),
        "away_team_id": pl.Int64(),
        **dict.fromkeys(_SLOTS, player_dtype),
        "seconds": pl.Float64(),
        "home_pts": pl.Int64(),
        "away_pts": pl.Int64(),
        "home_poss": pl.Int64(),
        "away_poss": pl.Int64(),
    }


_TOTALS: dict[str, pl.DataType] = {
    "minutes": pl.Float64(),
    "seconds": pl.Float64(),
    "poss": pl.Int64(),
    "opp_poss": pl.Int64(),
    "pts": pl.Int64(),
    "opp_pts": pl.Int64(),
    "plus_minus": pl.Int64(),
    "off_rtg": pl.Float64(),
    "def_rtg": pl.Float64(),
    "net_rtg": pl.Float64(),
    "off_rtg_n": pl.Int64(),
    "def_rtg_n": pl.Int64(),
    "net_rtg_n": pl.Int64(),
}
_KEY_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Utf8(),
    "team_id": pl.Int64(),
    "opp_team_id": pl.Int64(),
}


def game_player_impact_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`game_player_impact` for a league whose player ids are ``player_dtype``."""
    return {**_KEY_SCHEMA, "player_id": player_dtype, **_TOTALS}


def game_lineups_used_schema(player_dtype: pl.DataType) -> dict[str, pl.DataType]:
    """Columns of :func:`game_lineups_used` for a league whose player ids are ``player_dtype``."""
    players = {f"player_{i}": player_dtype for i in range(1, 6)}
    return {**_KEY_SCHEMA, "lineup_id": pl.Utf8(), **players, **_TOTALS}


def _at_last_foul(
    value: pl.Expr,
    is_foul: pl.Expr,
    *,
    game: str = "game_id",
    period: str | None = None,
    clock_ran: pl.Expr | None = None,
    clock: str | None = None,
) -> pl.Expr:
    """``value`` on the game's most recent foul row, null where that foul is not the row's own.

    The foul a free throw belongs to, shared by :func:`credit_free_throws_to_foul_lineup` and
    :func:`~sportsdataverse._common.game_stints.credit_free_throws_to_foul_row`. With ``period``, a
    foul from an earlier period counts only while no clock has run in the row's period: free
    throws filed at a period's opening tick were shot for the previous period's last foul (the
    lineup stats.nba.com credits them to). Once clock has run, an earlier period's foul is not
    the free throw's: its own foul went unlogged or was logged after it (2025-26 NBA: 12 such free
    throws, each with its shooting foul one row later), and the free throw keeps its own lineup.
    Without ``period``, any earlier foul of the game counts. The frame must be in game order and,
    with ``period``, carry ``seconds`` (the clock each row ran) or pass ``clock_ran``.

    With ``clock`` (and ``period``), a free throw whose most recent foul is at another clock
    reading, once clock has run in its period, takes the foul logged after it at its own reading
    instead, when there is one: its
    shooting foul, filed a row or two late (2025-26 NBA: 68 free throws, 56 of them with an
    unrelated earlier foul in the same period that would otherwise take them). pbpstats looks
    ahead for the foul the same way.

    Args:
        value: The expression to read on the foul row.
        is_foul: True on a foul row.
        game: The game key column.
        period: The period column, or None for the game-wide rule.
        clock_ran: True on a row once clock has run in its period; None derives it from ``seconds``
            (any earlier or own row of the period with positive ``seconds``). For frames whose
            ``seconds`` carry no clock.
        clock: The clock-reading column (any one value per instant of a period), for the foul
            logged after its free throw; None keeps the most recent foul. Used only with ``period``.

    Returns:
        An expression: ``value`` at the qualifying foul, null on rows with none.
    """
    foul = is_foul.fill_null(False)
    at = pl.when(foul).then(value).forward_fill().over(game)
    if period is None:
        return at
    foul_period = pl.when(foul).then(pl.col(period)).forward_fill().over(game)
    if clock_ran is None:
        # a count of clocked rows, not a sum: a clock correction (negative seconds) never unwinds it
        clock_ran = (pl.col("seconds").fill_null(0) > 0).cum_sum().over(game, period) > 0
    if clock is not None:
        last_clock = pl.when(foul).then(pl.col(clock)).forward_fill().over(game)
        later = pl.when(foul).then(value).backward_fill().over(game, period, clock)  # a foul at its reading
        other = last_clock.ne_missing(pl.col(clock)) | foul_period.ne_missing(pl.col(period))
        # not at a period's opening tick: those free throws are the previous period's last foul's
        use_later = later.is_not_null() & other & clock_ran.fill_null(False)
        at = pl.when(use_later).then(later).otherwise(at)
        foul_period = pl.when(use_later).then(pl.col(period)).otherwise(foul_period)
    own = (foul_period == pl.col(period)) | ~clock_ran
    return pl.when(own.fill_null(False)).then(at)


def credit_free_throws_to_foul_lineup(
    actions: pl.DataFrame,
    *,
    is_free_throw: pl.Expr,
    is_foul: pl.Expr,
    game: str = "game_id",
    period: str | None = None,
    clock_ran: pl.Expr | None = None,
    clock: str | None = None,
) -> pl.DataFrame:
    """Give each free throw the lineup on the floor at the game's most recent foul.

    ``actions`` must be sorted in game order and carry ``seconds``, ``home_pts`` and ``away_pts``.
    Only the points move: a free-throw row with clock on it (a period's tail, say) is split, its
    ``seconds`` staying on a row with the action's own lineup. A free throw with no earlier foul in
    the game (with ``period``: no foul of its own, see :func:`_at_last_foul`) keeps its own lineup.

    Args:
        actions: Action rows carrying ``home_1..5`` / ``away_1..5``, in game order.
        is_free_throw: True on a free-throw action.
        is_foul: True on a foul action (technical and flagrant fouls included).
        game: The game key column.
        period: The period column: a foul from an earlier period is not the free throw's once clock
            has run in its period (:func:`_at_last_foul`). None keeps the game-wide rule.
        clock_ran: With ``period``, True on a row once clock has run in its period. None derives it
            from ``seconds``; pass it when ``seconds`` is zeroed to move the slots only.
        clock: With ``period``, the clock-reading column: a free throw whose shooting foul is logged
            after it at the same reading takes that foul (:func:`_at_last_foul`).

    Returns:
        ``actions`` with the ten slot columns replaced and ``seconds`` zeroed on free-throw rows,
        plus one row per such free throw that had clock: its own lineup, its ``seconds``, no points.
        The split rows come last.
    """
    # The foul row's whole lineup as one struct (a null slot stays null), never a slot-by-slot fill.
    at_foul = _at_last_foul(pl.struct(_SLOTS), is_foul, game=game, period=period, clock_ran=clock_ran, clock=clock)
    marked = actions.with_columns(
        pl.when(is_free_throw.fill_null(False)).then(at_foul).alias("_at_foul"),
    )
    has = pl.col("_at_foul").is_not_null()
    clock = marked.filter(has & (pl.col("seconds") != 0)).with_columns(
        pl.col("home_pts") * 0, pl.col("away_pts") * 0
    )  # ponytail: the clock half of a split free throw, appended (row order does not matter downstream)
    credited = marked.with_columns(
        *[pl.when(has).then(pl.col("_at_foul").struct.field(c)).otherwise(pl.col(c)).alias(c) for c in _SLOTS],
        pl.when(has).then(pl.col("seconds") * 0).otherwise(pl.col("seconds")).alias("seconds"),
    )
    return pl.concat([credited, clock]).drop("_at_foul")


def games_with_possessions(rows: pl.DataFrame) -> pl.DataFrame:
    """Keep the impact rows of games that carry possessions.

    A season table counts a game only with both play-by-play and possessions: without possessions
    its points and minutes would land on players and units with no possessions.
    """
    played = (
        rows.group_by(["season", "game_id"])
        .agg((pl.col("home_poss") + pl.col("away_poss")).sum().alias("_poss"))
        .filter(pl.col("_poss") > 0)
        .drop("_poss")
    )
    return rows.join(played, on=["season", "game_id"], how="semi")


def _sides(rows: pl.DataFrame) -> pl.DataFrame:
    """Each stint twice, once from each team's side, with that side's players as a sorted list.

    A stint is the impact rows of one game that share all ten slots, summed first, so the per-side
    lists are built for a few hundred thousand stints a season, not millions of actions.
    """
    stints = rows.group_by(["season", "game_id", "home_team_id", "away_team_id", *_SLOTS]).agg(
        pl.col("seconds", "home_pts", "away_pts", "home_poss", "away_poss").sum()
    )
    return pl.concat(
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
            )
            for us, them, slots in (("home", "away", HOME_SLOTS), ("away", "home", AWAY_SLOTS))
        ]
    ).filter(pl.col("team_id").is_not_null())


def _per100(num: str, den: str) -> pl.Expr:
    """``num`` per 100 ``den``; null when ``den`` is 0."""
    return pl.when(pl.col(den) > 0).then(100 * pl.col(num) / pl.col(den))


def _rates(grouped: pl.DataFrame) -> pl.DataFrame:
    """Add minutes, +/-, the three ratings and their ``_n`` to summed totals."""
    return grouped.with_columns(
        (pl.col("seconds") / 60).alias("minutes"),
        (pl.col("pts") - pl.col("opp_pts")).alias("plus_minus"),
        _per100("pts", "poss").alias("off_rtg"),
        _per100("opp_pts", "opp_poss").alias("def_rtg"),
        pl.col("poss").alias("off_rtg_n"),
        pl.col("opp_poss").alias("def_rtg_n"),
        (pl.col("poss") + pl.col("opp_poss")).alias("net_rtg_n"),
    ).with_columns((pl.col("off_rtg") - pl.col("def_rtg")).alias("net_rtg"))


def _sum(frame: pl.DataFrame, by: list[str], *extra: pl.Expr) -> pl.DataFrame:
    """Sum the on-floor totals over ``by``."""
    return frame.group_by(by).agg(*[pl.col(c).sum() for c in _SUMS], *extra)


def game_player_impact(rows: pl.DataFrame, *, player_dtype: pl.DataType) -> pl.DataFrame:
    """Per player and game: minutes, on-court possessions, +/- and ORtg/DRtg/net.

    Args:
        rows: Impact rows (:func:`impact_row_schema`).
        player_dtype: The league's player id dtype.

    Returns:
        One row per ``(season, game_id, team_id, player_id)`` in
        :func:`game_player_impact_schema`, sorted by game, team and minutes (most first). A player
        whose side has no team id (a non-D1 college opponent) gets no row.
    """
    schema = game_player_impact_schema(player_dtype)
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    players = _sides(rows).explode("players").rename({"players": "player_id"}).drop_nulls("player_id")
    out = _rates(_sum(players, [*_KEYS, "player_id"]))
    return (
        out.select(list(schema))
        .cast(schema)
        .sort(["season", "game_id", "team_id", "minutes", "player_id"], descending=[False, False, False, True, False])
    )


def game_lineups_used(rows: pl.DataFrame, *, player_dtype: pl.DataType) -> pl.DataFrame:
    """Per five-man unit and game: minutes, possessions, +/- and ORtg/DRtg/net.

    Args:
        rows: Impact rows (:func:`impact_row_schema`).
        player_dtype: The league's player id dtype.

    Returns:
        One row per ``(season, game_id, team_id, lineup_id)`` in :func:`game_lineups_used_schema`.
        ``lineup_id`` is the five player ids, sorted and joined with ``-``; ``player_1..5`` are the
        same ids in that order. A unit is every stretch the same five shared the floor, so a unit
        that played twice in a game is one row. A stretch with fewer than five known players (a gap
        in the source lineup) is left out. Sorted by game, team and minutes (most first).
    """
    schema = game_lineups_used_schema(player_dtype)
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    sides = _sides(rows).filter(pl.col("players").list.len() == 5)
    sides = sides.with_columns(pl.col("players").cast(pl.List(pl.Utf8)).list.join("-").alias("lineup_id"))
    totals = _sum(sides, [*_KEYS, "lineup_id"], pl.col("players").first())
    out = _rates(totals).with_columns(
        pl.col("players").list.get(i, null_on_oob=True).alias(f"player_{i + 1}") for i in range(5)
    )
    return (
        out.select(list(schema))
        .cast(schema)
        .sort(["season", "game_id", "team_id", "minutes", "lineup_id"], descending=[False, False, False, True, False])
    )


def lineup_totals_schema() -> dict[str, pl.DataType]:
    """Columns of :func:`lineup_totals_check`: the keys, then each total for the units and for the team.

    Returns:
        ``season`` (Int64), ``game_id`` (String), ``team_id`` and ``opp_team_id`` (Int64), then
        ``unit_<total>`` and ``team_<total>`` for ``seconds`` (Float64), ``poss``, ``opp_poss``,
        ``pts`` and ``opp_pts`` (Int64).

    Example:
        ``pl.DataFrame(schema=lineup_totals_schema())`` is the empty result.

    See Also:
        :func:`lineup_totals_check`.
    """
    return {
        **_KEY_SCHEMA,
        **{f"{who}_{c}": (pl.Float64() if c == "seconds" else pl.Int64()) for c in _SUMS for who in ("unit", "team")},
    }


def lineup_totals_check(rows: pl.DataFrame, finals: pl.DataFrame | None = None) -> pl.DataFrame:
    """The team-games whose five-man units do not add up to the team's game.

    :func:`game_lineups_used` keeps the stretches with five known players on a side. When the
    source lineup lists a player twice or leaves a slot empty, the stretch drops out of the units
    and their sums fall short of the team; when the points are wrong, the units disagree with the
    box score. This compares, per team and game, the units' ``seconds``, ``poss``, ``opp_poss``,
    ``pts`` and ``opp_pts`` with the team's: every action and possession row for the clock and
    possessions, and the final score in ``finals`` for the points (the rows' own action points
    where ``finals`` has no score for the game).

    Args:
        rows: Impact rows (:func:`impact_row_schema`).
        finals: Optional ``game_id`` (String), ``team_id`` (Int64) and ``pts`` (Int64, null while
            unknown): each team's final score, the box-score reference. A team-game listed twice
            uses its first known score.

    Returns:
        One row per ``(season, game_id, team_id)`` that disagrees, in :func:`lineup_totals_schema`
        (``unit_<total>`` beside ``team_<total>``), sorted by game and team; zero rows when every
        team-game adds up. Seconds count as equal within 0.5 s.

    Raises:
        TypeError: ``finals.game_id`` is not String (an integer id has lost its leading zeros and
            would match no game).
        polars.exceptions.ColumnNotFoundError: ``finals`` lacks ``game_id``, ``team_id`` or ``pts``.

    Example:
        ``lineup_totals_check(rows, finals).select("game_id", "team_id", "unit_pts", "team_pts")``
        lists the team-games whose five-man units miss the final score.

    See Also:
        :func:`sportsdataverse.nba.nba_game_impact.nba_lineup_totals_check`, the NBA / WNBA
        wrapper that reads the finals from the schedule.
    """
    schema = lineup_totals_schema()
    if rows.height == 0:
        return pl.DataFrame(schema=schema)
    full = pl.col("players").list.len() == 5
    totals = (
        _sides(rows)
        .group_by(list(_KEYS))
        .agg(
            *[pl.col(c).filter(full).sum().alias(f"unit_{c}") for c in _SUMS],
            *[pl.col(c).sum().alias(f"team_{c}") for c in _SUMS],
        )
    )
    if finals is not None:
        missing = [c for c in ("game_id", "team_id", "pts") if c not in finals.columns]
        if missing:
            raise pl.exceptions.ColumnNotFoundError(f"finals lacks {', '.join(missing)}")
    if finals is not None and finals.height:
        if finals.schema["game_id"] != pl.Utf8:
            raise TypeError(f"finals.game_id must be String, got {finals.schema['game_id']}")
        box = finals.select("game_id", pl.col("team_id").cast(pl.Int64), pl.col("pts").cast(pl.Int64))
        box = box.drop_nulls("pts").unique(["game_id", "team_id"], keep="first", maintain_order=True)
        for side, team in (("pts", "team_id"), ("opp_pts", "opp_team_id")):
            totals = (
                totals.join(
                    box.rename({"team_id": team, "pts": "_box"}), on=["game_id", team], how="left", validate="m:1"
                )
                .with_columns(pl.coalesce("_box", f"team_{side}").alias(f"team_{side}"))
                .drop("_box")
            )
    off = pl.any_horizontal(
        (pl.col(f"unit_{c}") - pl.col(f"team_{c}")).abs() > 0.5
        if c == "seconds"
        else pl.col(f"unit_{c}") != pl.col(f"team_{c}")
        for c in _SUMS
    )
    return totals.filter(off).select(list(schema)).cast(schema).sort(["season", "game_id", "team_id"])
