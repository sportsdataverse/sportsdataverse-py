"""Box-score builders shared by the CFB and NFL play-by-play processors.

Everything here operates on the processors' post-pipeline plays frame and the
credited-team columns :mod:`sportsdataverse.football.attribution` resolves
(``def_pos_team`` / ``forced_fumble_team`` / ``fumble_recovery_team`` /
``punt_return_team`` / ``kick_return_team``), so the two leagues emit the same
player-level defensive and specialist sections and the same air-yards keys.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from functools import reduce
from typing import NamedTuple, TypeVar

import polars as pl

__all__ = [
    "air_yards_box",
    "build_defensive_players_box",
    "build_situation_box",
    "build_specialists_box",
    "fill_missing",
    "fill_numbers",
    "group_totals",
    "player_event_box",
    "sack_part",
]

#: A plays frame, eager or lazy: what goes in comes out.
_Plays = TypeVar("_Plays", pl.DataFrame, pl.LazyFrame)


def _ordered_rows(df: "pl.DataFrame", team: str, name: str, volume: str | None = None) -> "pl.DataFrame":
    """Rows in a total order: ``volume`` descending (when given), then team, then name.

    ``group_by`` emits groups in arbitrary order, so a table sorted on volume alone
    -- or not at all -- came out tied players (two receivers with one target each)
    in a different order on every run. The same game rendered twice never matched,
    and live tables reshuffled between refreshes. Team + name make the order total:
    both are the grouping keys, so no two rows share them.
    """
    keys = [c for c in (volume, team, name) if c is not None and c in df.columns]
    if not keys:
        return df
    return df.sort(keys, descending=[c == volume for c in keys], nulls_last=True, maintain_order=True)


def _home_first(df: pl.DataFrame, team: str, home: int) -> pl.DataFrame:
    """One-row-per-team table in a total order: the home team, then the rest by team id.

    The team tables are built by ``group_by`` + full joins, so without a sort the
    two rows came out in a different order in every process (R828-4). ``team`` is
    the grouping key, so no two rows share it; in a two-team game this is
    ``[home, away]``, the order the turnover table already used.
    """
    if team not in df.columns:
        return df
    return df.sort([pl.col(team) != home, pl.col(team)], nulls_last=True, maintain_order=True)


def air_yards_box(pass_box: "pl.DataFrame", key: str) -> "pl.DataFrame":
    """Per-``key`` air-yards / YAC aggregate for the passer + receiver box scores.

    Runs on the UNFILLED pass frame: ``_fill_missing`` zero-fills numerics, and a
    zero air-yard is a real observation (a screen) while a null means ESPN's text
    carried no catch spot (pre-2025 games, sacks, throwaways). Every output is null
    when no play in the group has ``air_yards``, so a game without the data shows
    blanks, not 0.0.

    Columns: ``AirYds`` (all attempts), ``aDOT`` (mean air yards per attempt with
    data), ``CompAirYds`` (completions only), ``YAC``, and ``AirYdsPct``
    (``CompAirYds / Yds`` -- share of receiving yards earned in the air).
    """
    has_air = pl.col("air_yards").is_not_null()
    return (
        group_totals(
            pass_box,
            ["pos_team", key],
            _n_air=has_air.sum(),
            AirYds=pl.col("air_yards").sum(),
            aDOT=pl.col("air_yards").mean(),
            CompAirYds=pl.when(pl.col("completion") == True).then(pl.col("air_yards")).otherwise(None).sum(),
            YAC=pl.col("yards_after_catch").sum(),
            _yds=pl.col("yds_receiving").sum(),
        )
        .with_columns(
            AirYds=pl.when(pl.col("_n_air") > 0).then(pl.col("AirYds")).otherwise(None),
            CompAirYds=pl.when(pl.col("_n_air") > 0).then(pl.col("CompAirYds")).otherwise(None),
            YAC=pl.when(pl.col("_n_air") > 0).then(pl.col("YAC")).otherwise(None),
        )
        .with_columns(
            AirYdsPct=pl.when((pl.col("_n_air") > 0) & (pl.col("_yds") != 0))
            .then(pl.col("CompAirYds") / pl.col("_yds"))
            .otherwise(None)
        )
        .drop("_n_air", "_yds")
        .with_columns(
            pos_team=pl.col("pos_team").cast(pl.Int32),  # join key: both boxes cast pos_team Int32 first
            aDOT=pl.col("aDOT").cast(pl.Float32).round(2),
            AirYdsPct=pl.col("AirYdsPct").cast(pl.Float32).round(2),
        )
    )


def fill_missing(df: _Plays) -> _Plays:
    """Fill nulls for aggregation: 0.0 for numerics, False for booleans.

    ``DataFrame.fill_null(0.0)`` is a SILENT NO-OP on Boolean columns -- polars
    leaves boolean nulls untouched when the fill value is a float, with no error
    and no warning. Any `.mean()` on such a column then averages over the
    non-null rows only, which for a flag that is null-where-absent means it
    averages over exactly the True rows and returns 1.0.

    That is how `rushing_power_rate` shipped as 1.0 for every team in every
    season: `power_rush_attempt` is null on the 159,513 non-power plays of 2024
    and True on 3,437, so the rate read 1.0 instead of 3437/63017 = 0.055.
    A rate pinned at exactly 1.0 is visible; the same bug on a less extreme flag
    would not be, which is why the fill is centralized here rather than patched
    at the one call site that happened to be caught.
    """
    return df.with_columns(pl.col(pl.Boolean).fill_null(False)).fill_null(0.0)


def fill_numbers(df: _Plays) -> _Plays:
    """The NFL box's fill: 0.0 for numerics, and nulls stay in booleans (:func:`fill_missing` fills both)."""
    return df.fill_null(0.0)


def _reads(*exprs: pl.Expr) -> list[str]:
    """The columns the expressions read, each once, in first-use order."""
    return list(dict.fromkeys(name for expr in exprs for name in expr.meta.root_names()))


def group_totals(
    frame: pl.DataFrame,
    keys: list[str],
    *,
    where: pl.Expr | None = None,
    fill: Callable[[pl.LazyFrame], pl.LazyFrame] | None = None,
    **aggs: pl.Expr,
) -> pl.DataFrame:
    """``frame.filter(where).pipe(fill).group_by(keys).agg(**aggs)``, run on the columns it reads alone.

    The plays frame has 300 to 600 columns and a table reads about ten of them. Filtering and filling the rest is
    most of what a box costs, and Game on Paper builds one for each quarter and half of a game. The numbers are the
    plain chain's: a column no expression names cannot change them. So name every column with ``pl.col("...")``; a
    selector or a pattern is not looked up.

    Args:
        frame: The plays.
        keys: The grouping columns.
        where: Rows to keep, before ``fill``; every row when omitted.
        fill: Null handling for the kept rows (:func:`fill_missing`, or the NFL's numbers-only fill).
        **aggs: The output columns.

    Returns:
        One row per group, in no set order.

    Raises:
        polars.exceptions.ColumnNotFoundError: ``frame`` lacks a column that is read.

    Example:
        Rushing yards for each offense::

            import polars as pl
            from sportsdataverse.football.box import fill_missing, group_totals
            rush = pl.col("rush") == True
            group_totals(plays, ["pos_team"], where=rush, fill=fill_missing, yards=pl.col("yds_rushed").sum())
    """
    exprs = [*aggs.values()] if where is None else [where, *aggs.values()]
    rows = frame.select(*dict.fromkeys([*keys, *_reads(*exprs)])).lazy()
    if where is not None:
        rows = rows.filter(where)
    if fill is not None:
        rows = fill(rows)
    return rows.group_by(keys).agg(**aggs).collect(engine="in-memory")


class _TeamRushTables(NamedTuple):
    """Keep the five groups separate for each league's team joins and column order."""

    counts: pl.DataFrame
    scrimmage: pl.DataFrame
    power: pl.DataFrame
    rushing: pl.DataFrame
    opportunity: pl.DataFrame


def _team_rush_totals(
    rows: pl.DataFrame,
    *,
    where: pl.Expr | None = None,
    fill: Callable[[pl.LazyFrame], pl.LazyFrame] | None = None,
    **metrics: pl.Expr,
) -> pl.DataFrame:
    return (
        group_totals(rows, ["pos_team"], where=where, fill=fill, **metrics)
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def _team_rush_tables(
    plays: pl.DataFrame,
    attempts: pl.DataFrame,
    *,
    yards: pl.Expr,
    fill: Callable[[pl.LazyFrame], pl.LazyFrame],
) -> _TeamRushTables:
    """Aggregate the league's credited attempts separately from designed-rush rates.

    The caller prepares the attempts and their yards, including kneels in both
    leagues and sacks in college. Only the rate tables need a null policy.
    Keep each filter separate so a team without power attempts or opportunities
    gets no row in that table.
    """
    counts = _team_rush_totals(attempts, rushing_attempts=pl.len(), rushing_yards=yards.sum())
    scrimmage_play = pl.col("scrimmage_play") == True
    scrimmage = _team_rush_totals(
        plays,
        where=scrimmage_play,
        fill=fill,
        rushes_rate=pl.col("rush").mean(),
        first_downs_created=pl.col("first_down_created").sum(),
        first_downs_created_rate=pl.col("first_down_created").mean(),
    )
    power = _team_rush_totals(
        plays,
        where=(pl.col("power_rush_attempt") == True) & scrimmage_play,
        fill=fill,
        EPA_rushing_power=pl.col("EPA").sum(),
        EPA_rushing_power_per_play=pl.col("EPA").mean(),
        rushing_power_success=pl.col("power_rush_success").sum(),
        rushing_power_success_rate=pl.col("power_rush_success").mean(),
        rushing_power=pl.col("power_rush_attempt").sum(),
    )

    # Cast before aggregation to preserve the precision and rounding of the box.
    rush_plays = plays.with_columns(
        pl.col("opp_highlight_yards", "highlight_yards", "line_yards", "second_level_yards", "open_field_yards").cast(
            pl.Float32
        )
    )
    designed_rush = (pl.col("rush") == True) & scrimmage_play
    rushing = _team_rush_totals(
        rush_plays,
        where=designed_rush,
        fill=fill,
        rushing_stuff=pl.col("stuffed_run").sum(),
        rushing_stuff_rate=pl.col("stuffed_run").mean(),
        rushing_stopped=pl.col("stopped_run").sum(),
        rushing_stopped_rate=pl.col("stopped_run").mean(),
        rushing_opportunity=pl.col("opportunity_run").sum(),
        rushing_opportunity_rate=pl.col("opportunity_run").mean(),
        rushing_highlight=pl.col("highlight_run").sum(),
        rushing_highlight_rate=pl.col("highlight_run").mean(),
        rushing_highlight_yards=pl.col("highlight_yards").sum(),
        line_yards=pl.col("line_yards").sum(),
        line_yards_per_carry=pl.col("line_yards").mean(),
        second_level_yards=pl.col("second_level_yards").sum(),
        open_field_yards=pl.col("open_field_yards").sum(),
    )
    opportunity = _team_rush_totals(
        rush_plays,
        where=designed_rush & (pl.col("opportunity_run") == True),
        fill=fill,
        rushing_highlight_yards_per_opp=pl.col("opp_highlight_yards").mean(),
    )
    return _TeamRushTables(counts, scrimmage, power, rushing, opportunity)


def _receiver_box(
    passes: pl.DataFrame,
    *,
    yards: pl.Expr,
    fill: Callable[[pl.LazyFrame], pl.LazyFrame],
    fumble_credit: pl.Expr | None = None,
) -> pl.DataFrame:
    """Aggregate credited receiving yards and fumbles, then attach target air yards.

    The league supplies the yardage expression and null policy. Filtering only
    the two fumble sums keeps intercepted targets in the other denominators.
    """
    fumbles, lost = pl.col("fumble_vec"), pl.col("fumble_lost")
    if fumble_credit is not None:
        fumbles, lost = fumbles.filter(fumble_credit), lost.filter(fumble_credit)
    keys = ["pos_team", "receiver_player_name"]
    return (
        group_totals(
            passes,
            keys,
            fill=fill,
            Rec=pl.col("completion").sum(),
            Tar=pl.col("target").sum(),
            Yds=yards.sum(),
            Rec_TD=pl.col("pass_td").sum(),
            YPT=yards.mean(),
            EPA=pl.col("EPA").sum(),
            EPA_per_Play=pl.col("EPA").mean(),
            WPA=pl.col("wpa").sum(),
            SR=pl.col("EPA_success").mean(),
            Fum=fumbles.sum(),
            Fum_Lost=lost.sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        .join(air_yards_box(passes, "receiver_player_name"), on=keys, how="left")
    )


def _first_down_flag(name: str) -> pl.Expr:
    return (pl.col(name) == True).fill_null(False)


def _first_down_by_yards(nfl: bool = False) -> pl.Expr:
    """Whether a play gained a first down by yards, as ESPN's box counts it.

    Every NFL rushing or passing touchdown is one, a college one only where it reached the line to gain (goal to go
    has none). On an NFL play that stood and drew a foul, the pass's or run's own yards decide: ``statYardage``, which
    ``first_down_yards`` reads, holds the foul's yards too (4015472312401: a 2-yard catch on 2nd and 9 and a 15-yard
    roughing foul is a first down by penalty only).
    """
    yards = _first_down_flag("first_down_yards")
    if not nfl:
        return yards
    thrown = _first_down_flag("pass")
    offense = _first_down_flag("rush") | thrown
    own = pl.when(thrown).then(pl.col("yds_receiving")).otherwise(pl.col("yds_rushed")).cast(pl.Float64, strict=False)
    to_go = pl.col("start.distance").cast(pl.Float64, strict=False)
    fouled = _first_down_flag("penalty_flag") & ~_first_down_flag("penalty_no_play") & offense
    by_own_yards = fouled & own.is_not_null() & (to_go > 0).fill_null(False)
    touchdown = _first_down_flag("td_play") & _first_down_flag("offense_score_play") & offense
    return pl.when(by_own_yards).then((own >= to_go).fill_null(False)).otherwise(yards) | touchdown


def _first_down_created() -> pl.Expr:
    """College ``first_down_created``: the play gave its offense a first down, by yards or by penalty.

    It counts as ESPN's box does, so the leagues differ on touchdowns (:func:`_first_down_by_yards`): with goal-to-go
    touchdowns counted, college 2014-2020 falls from 74.0% of team-games equal to ESPN's total to 25.9%, and without
    them the NFL falls from 94.9% to 27.6%. A play a penalty wiped out gives one only if the foul did. The NFL's is
    ``nfl_pbp._nfl_first_down_created``.
    """
    return _first_down_by_yards() | _first_down_flag("first_down_penalty")


def _first_down_counts(nfl: bool = False) -> dict[str, pl.Expr]:
    """Aggregations for a team's first downs: ``first_downs`` and the three parts that add up to it.

    The one rule behind both leagues' team boxes and CFB's ESPN parity check (``boxscore_parity``), counted for the
    team in possession:

    * ``passing_first_downs``: first downs by yards (:func:`_first_down_by_yards`) on a ``pass`` play, or on a play
      flagged neither ``pass`` nor ``rush`` whose text is a pass (a fumbled catch, a pass ESPN typed "Penalty",
      complete or not).
    * ``rushing_first_downs``: every other first down by yards, so the parts always add up.
    * ``penalty_first_downs``: first downs by penalty. In college a play that gained the line is a first down by yards
      only, so each play counts once. ESPN's NFL box counts a play that gained the line and also drew a penalty first
      down in both, and so does this one: the total can be higher than the number of plays.
    """
    yards = _first_down_by_yards(nfl)
    if nfl:  # first_down_created knows the ones a foul by the offense took back
        yards &= _first_down_flag("first_down_created")
    pass_text = pl.col("text").str.contains(r"(?i)\bpass (?:complete|incomplete|to|from)\b").fill_null(False)
    passing = yards & (_first_down_flag("pass") | (~_first_down_flag("rush") & pass_text))
    if nfl:  # first_down_created without yards holds the 2002-2004 ones inferred from the next snap
        penalty = _first_down_flag("penalty_1st_conv") | (_first_down_flag("first_down_created") & ~yards)
    else:
        penalty = _first_down_flag("first_down_penalty") & ~yards
    parts = {
        "passing_first_downs": passing,
        "rushing_first_downs": yards & ~passing,
        "penalty_first_downs": penalty,
    }
    counts = {name: expr.cast(pl.Int64).sum() for name, expr in parts.items()}
    return {"first_downs": pl.sum_horizontal(*counts.values()), **counts}


def _first_down_box(play_df: pl.DataFrame, nfl: bool = False) -> pl.DataFrame:
    """One row per offense (``pos_team``) with the :func:`_first_down_counts` columns, over every play."""
    return group_totals(
        play_df, ["pos_team"], where=pl.col("pos_team").is_not_null(), **_first_down_counts(nfl)
    ).with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))


_START_EP_NEED = {"scrimmage_play", "pos_team", "drive.id", "start.yardsToEndzone"}


def _drive_first_snaps(df: "pl.DataFrame") -> "pl.DataFrame":
    """Each offense's first scrimmage snap of each drive: ``pos_team, drive.id, start_yte``."""
    return (
        df.select(sorted(_START_EP_NEED))
        .filter((pl.col("scrimmage_play") == True) & pl.col("drive.id").is_not_null())  # noqa: E712
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32, strict=False))
        .filter(pl.col("pos_team").is_not_null())
        .group_by(["pos_team", "drive.id"], maintain_order=True)
        .agg(start_yte=pl.col("start.yardsToEndzone").first())
    )


def _avg_start_ep(
    play_df: "pl.DataFrame", curve: "pl.DataFrame", full_game: "pl.DataFrame | None" = None
) -> "pl.DataFrame":
    """Mean expected points of each offense's drive starts, on the league's field-position curve.

    A drive starts at its first scrimmage snap's ``start.yardsToEndzone``; its value is the
    curve's EP at own yard line ``100 - start.yardsToEndzone`` (clipped to 1..99), and a
    team's value is the mean over its drives. This is the number Game on Paper put in its
    Drives table and feeds its Paper Index field-position input. Only scrimmage snaps count, as
    in Game on Paper: a drive that opens with a pre-snap penalty is valued at the post-penalty
    spot, and a drive with no scrimmage snap is left out, so the drive count can differ from
    the ``drives`` and ``avg_field_position`` rows.

    ``full_game`` is the whole game's frame when ``play_df`` is a window of it (a quarter,
    a half): the window's drives are the ones with a snap in it, each valued at its first
    snap of the GAME, so a drive carried over from the previous quarter keeps its real
    start. A window drive missing from ``full_game`` falls back to its first snap in
    ``play_df``.

    Returns:
        ``pos_team: Int32, avg_start_ep: Float64``, one row per offense with a drive;
        empty when ``play_df`` lacks the drive columns.
    """
    empty = pl.DataFrame(schema={"pos_team": pl.Int32, "avg_start_ep": pl.Float64})
    if not _START_EP_NEED <= set(play_df.columns):
        return empty
    keys = ["pos_team", "drive.id"]
    starts = _drive_first_snaps(play_df)
    if isinstance(full_game, pl.DataFrame) and _START_EP_NEED <= set(full_game.columns):
        game = _drive_first_snaps(full_game).rename({"start_yte": "_game_yte"}).with_columns(_in_game=pl.lit(True))
        for k in keys:  # join keys must agree: a window frame typed apart from its game would mis-match
            assert starts.schema[k] == game.schema[k], f"{k}: {starts.schema[k]} vs {game.schema[k]}"
        starts = starts.join(game, on=keys, how="left").with_columns(
            start_yte=pl.when(pl.col("_in_game") == True)  # noqa: E712
            .then(pl.col("_game_yte"))
            .otherwise(pl.col("start_yte"))
        )
    if starts.height == 0:
        return empty
    assert curve.schema["yardline_own"] == pl.Int64, f"curve yardline_own is {curve.schema['yardline_own']}"
    return (
        starts.with_columns(yardline_own=(100 - pl.col("start_yte")).cast(pl.Int64).clip(1, 99))
        .join(curve.select("yardline_own", "ep"), on="yardline_own", how="left")
        .group_by("pos_team", maintain_order=True)
        .agg(avg_start_ep=pl.col("ep").mean().cast(pl.Float64))
    )


def player_event_box(
    play_df: pl.DataFrame,
    name_col: str,
    out: str,
    team_col: str,
    yds_col: str | None = None,
    team_out: str | None = None,
    extra_filter: pl.Expr | None = None,
) -> pl.DataFrame | None:
    """Count non-null occurrences of `name_col` per (team, player); sum `yds_col`.

    `team_col` is the column to group by (the resolved credited-team). `team_out`
    optionally renames it back to the section's canonical join key (e.g. group by
    `fumble_recovery_team` but emit it as `def_pos_team` so the section reduce-join
    still aligns). `extra_filter` optionally narrows the qualifying plays (e.g.
    takeaway-only fumble recoveries).
    """
    if name_col not in play_df.columns or team_col not in play_df.columns:
        return None
    needed = [name_col, team_col]
    if yds_col is not None and yds_col in play_df.columns:
        needed.append(yds_col)
    if extra_filter is not None:
        needed += _reads(extra_filter)
    f = play_df.select(*dict.fromkeys(needed)).filter(pl.col(name_col).is_not_null() & pl.col(team_col).is_not_null())
    if extra_filter is not None:
        f = f.filter(extra_filter)
    if f.height == 0:
        return None
    aggs = [pl.len().alias(out)]
    if yds_col is not None and yds_col in play_df.columns:
        aggs.append(pl.col(yds_col).sum().alias(f"{out}_yards"))
    g = f.group_by([team_col, name_col]).agg(aggs).rename({name_col: "player_name"})
    if team_out and team_out != team_col:
        g = g.rename({team_col: team_out})
    return g


def sack_part(play_df: pl.DataFrame) -> pl.DataFrame | None:
    """Per-player sacks with the official split-sack convention (#93).

    An assisted/split sack (``sack_player_name2`` populated) credits 0.5
    sacks -- and half the sack yardage -- to each participant, so the sum
    of player sacks always equals the team's sack-play count.
    """
    if "sack_player_name" not in play_df.columns or "def_pos_team" not in play_df.columns:
        return None
    has2 = "sack_player_name2" in play_df.columns
    split = pl.col("sack_player_name2").is_not_null() if has2 else pl.lit(False)
    credit = pl.when(split).then(pl.lit(0.5)).otherwise(pl.lit(1.0))
    yds = pl.col("yds_sacked").cast(pl.Float64).fill_null(0.0) if "yds_sacked" in play_df.columns else pl.lit(0.0)
    needed = ("def_pos_team", "sack_player_name", "sack_player_name2", "yds_sacked")
    play_df = play_df.select(c for c in needed if c in play_df.columns)
    base = play_df.filter(pl.col("sack_player_name").is_not_null() & pl.col("def_pos_team").is_not_null())
    frames = [
        base.select(
            pl.col("def_pos_team"),
            pl.col("sack_player_name").alias("player_name"),
            credit.alias("sacks"),
            (yds * credit).alias("sacks_yards"),
        ),
    ]
    if has2:
        second = play_df.filter(
            pl.col("sack_player_name2").is_not_null() & pl.col("def_pos_team").is_not_null(),
        )
        frames.append(
            second.select(
                pl.col("def_pos_team"),
                pl.col("sack_player_name2").alias("player_name"),
                pl.lit(0.5).alias("sacks"),
                (yds * 0.5).alias("sacks_yards"),
            ),
        )
    long = pl.concat(frames)
    if long.height == 0:
        return None
    return long.group_by(["def_pos_team", "player_name"]).agg(
        pl.col("sacks").sum(),
        pl.col("sacks_yards").sum(),
    )


def _player_rows(parts: list[pl.DataFrame | None], team: str) -> list[dict[str, object]]:
    """Join only events that occurred, preserving the first event's column order."""
    frames = [part for part in parts if part is not None]
    if not frames:
        return []
    players = (
        reduce(
            lambda left, right: left.join(right, on=[team, "player_name"], how="full", coalesce=True),
            frames,
        )
        .fill_null(0)
        .with_columns(pl.col(team).cast(pl.Int32))
    )
    return json.loads(_ordered_rows(players, team, "player_name").write_json())


# #93: exclude own recoveries -- a recovery is a defensive (takeaway) event
# only when the recovering side is not the fumbling side. Rows where the
# fumbling side could not be parsed are kept (cannot prove own recovery).


def build_defensive_players_box(play_df: pl.DataFrame) -> list[dict[str, object]]:
    """Per-player defensive events (sacks with the split-sack convention, pass breakups,
    interceptions, forced fumbles, takeaway fumble recoveries) as JSON-ready records."""
    takeaway_only = (
        pl.col("fumbling_team").is_null() | (pl.col("fumble_recovery_team") != pl.col("fumbling_team"))
        if "fumbling_team" in play_df.columns
        else None
    )
    def_parts = [
        sack_part(play_df),
        player_event_box(play_df, "pass_breakup_player_name", "pass_breakups", "def_pos_team"),
        player_event_box(play_df, "interception_player_name", "interceptions", "def_pos_team", "yds_int_return"),
        # #93: group by forced_fumble_team (opposite the fumbling side) so a
        # coverage player forcing a punt/kick-return fumble is credited to the
        # kicking team, not blindly to def_pos_team.
        player_event_box(
            play_df,
            "fumble_forced_player_name",
            "forced_fumbles",
            "forced_fumble_team",
            team_out="def_pos_team",
        ),
        player_event_box(
            play_df,
            "fumble_recovered_player_name",
            "fumble_recoveries",
            "fumble_recovery_team",
            "yds_fumble_return",
            team_out="def_pos_team",
            extra_filter=takeaway_only,
        ),
    ]
    return _player_rows(def_parts, "def_pos_team")


def build_specialists_box(play_df: pl.DataFrame) -> list[dict[str, object]]:
    """Per-player kicking / punting / return events as JSON-ready records."""
    # Credit the receiving team, falling back to ESPN's possession team
    # when the returner's abbreviation could not be resolved.
    if "kick_return_team" in play_df.columns:
        play_df = play_df.with_columns(
            _kick_return_credit_team=pl.coalesce(pl.col("kick_return_team"), pl.col("pos_team")),
        )
        _kick_return_team_col = "_kick_return_credit_team"
    else:
        _kick_return_team_col = "pos_team"
    spec_parts = [
        player_event_box(play_df, "fg_kicker_player_name", "field_goals", "pos_team", "yds_fg"),
        player_event_box(play_df, "punter_player_name", "punts", "pos_team", "yds_punted"),
        player_event_box(
            play_df,
            "kickoff_return_player_name",
            "kick_returns",
            _kick_return_team_col,
            "yds_kickoff_return",
            team_out="pos_team",
        ),
        player_event_box(
            play_df,
            "punt_return_player_name",
            "punt_returns",
            "punt_return_team",
            "yds_punt_return",
            team_out="pos_team",
        ),
    ]
    return _player_rows(spec_parts, "pos_team")


def _one_name_per_player(play_df: pl.DataFrame) -> pl.DataFrame:
    """Give each passer / rusher / receiver id one name, its most common spelling in the frame.

    ESPN spells a player two ways in one game ("Andy Dalton" on the plays with participants, "A.Dalton"
    off the text; CFB's "Noah Kim" / "N. Kim"), and the box groups by name, so a variant split him into a
    second row (NFL 2019_07_JAX_CIN, CFB 401866408, #623). The name is chosen across every role an
    id plays, so a quarterback's passes and runs carry the same spelling (the QBR box joins them by
    name). A play with no id, or an id with no name, keeps its own.
    """
    roles = [
        r
        for r in ("passer", "rusher", "receiver")
        if f"{r}_player_id" in play_df.columns and f"{r}_player_name" in play_df.columns
    ]
    if not roles:
        return play_df
    # one key dtype for every role's id (Int64 here, Utf8 elsewhere): a Utf8 copy, never a float cast
    names = pl.concat(
        [
            play_df.select(
                pl.col(f"{r}_player_id").cast(pl.Utf8).alias("_id"), pl.col(f"{r}_player_name").alias("_name")
            )
            for r in roles
        ]
    ).drop_nulls()
    canon = dict(names.group_by("_id").agg(pl.col("_name").mode().sort().first()).iter_rows())
    out = play_df.with_columns(
        pl.coalesce(
            pl.col(f"{r}_player_id").cast(pl.Utf8).replace_strict(canon, default=None, return_dtype=pl.Utf8),
            pl.col(f"{r}_player_name"),
        ).alias(f"{r}_player_name")
        for r in roles
    )
    if {"athlete_name", "passer_player_name", "rusher_player_name"} <= set(out.columns):
        # the QBR box filters and groups on athlete_name, which was derived from the variant spellings
        out = out.with_columns(
            athlete_name=pl.when(pl.col("passer_player_name").is_not_null())
            .then(pl.col("passer_player_name"))
            .when(pl.col("rusher_player_name").is_not_null())
            .then(pl.col("rusher_player_name"))
            .otherwise(pl.col("athlete_name"))
        )
    return out


def _situation_totals(frame: pl.DataFrame, **metrics: pl.Expr) -> pl.DataFrame:
    return (
        frame.group_by("pos_team")
        .agg(**metrics)
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def _success_box(frame: pl.DataFrame, count: str, rate: str) -> pl.DataFrame:
    values = pl.col("EPA_success")
    return _situation_totals(frame, **{count: values.sum(), rate: values.mean()})


def _situation_split(frame: pl.DataFrame, kind: str, prefix: str, success_name: str) -> pl.DataFrame:
    return _situation_totals(
        frame.filter(pl.col(kind) == True),
        **{
            prefix: pl.col(kind).sum(),
            f"EPA_{prefix}": pl.col("EPA").sum(),
            f"EPA_{prefix}_per_play": pl.col("EPA").mean(),
            success_name: pl.col("EPA_success").sum(),
            f"{success_name}_rate": pl.col("EPA_success").mean(),
        },
    )


def _down_type_box(scrimmage: pl.DataFrame, flag: str) -> pl.DataFrame:
    return _situation_totals(
        scrimmage.filter(pl.col(flag) == True),
        **{
            f"EPA_success_{flag}": pl.col("EPA_success").sum(),
            f"EPA_success_{flag}_rate": pl.col("EPA_success").mean(),
            f"EPA_{flag}": pl.col("EPA").sum(),
            f"EPA_{flag}_per_play": pl.col("EPA").mean(),
            f"{flag}s": pl.col(flag).sum(),
        },
    )


#: every column :func:`build_situation_box` reads itself, beside the two late-down rates its caller passes
_SITUATION_COLUMNS = (
    "pos_team",
    "scrimmage_play",
    "early_down",
    "late_down",
    "middle_8",
    "pass",
    "rush",
    "rz_play",
    "start.down",
    "standard_down",
    "passing_down",
    "late_down_pass",
    "late_down_rush",
    "first_down_created",
    "EPA",
    "EPA_success",
    "EPA_success_late_down",
    "EPA_success_late_down_pass",
    "EPA_success_late_down_rush",
)


def build_situation_box(play_df: pl.DataFrame, *, late_pass_rate: pl.Expr, late_rush_rate: pl.Expr) -> pl.DataFrame:
    """Aggregate each offense's scrimmage plays in the published column order.

    Aggregate filtered frames separately. A team with no plays in a situation
    needs nulls from the full join, not zeros from a conditional sum. CFB and
    NFL supply their own late-down denominators and null handling.
    """
    needed = dict.fromkeys((*_SITUATION_COLUMNS, *_reads(late_pass_rate, late_rush_rate)))
    scrimmage = play_df.select(*needed).filter(pl.col("scrimmage_play") == True)

    early = scrimmage.filter(pl.col("early_down") == True)
    middle = scrimmage.filter(pl.col("middle_8") == True)
    sections = [
        _success_box(scrimmage, "EPA_success", "EPA_success_rate"),
        _success_box(scrimmage.filter(pl.col("pass") == True), "EPA_success_pass", "EPA_success_pass_rate"),
        _success_box(scrimmage.filter(pl.col("rush") == True), "EPA_success_rush", "EPA_success_rush_rate"),
        _success_box(scrimmage.filter(pl.col("rz_play") == True), "EPA_success_rz", "EPA_success_rate_rz"),
        _success_box(scrimmage.filter(pl.col("start.down") == 3), "EPA_success_third", "EPA_success_rate_third"),
        _situation_totals(
            early,
            EPA_success_early_down=pl.col("EPA_success").sum(),
            EPA_success_early_down_rate=pl.col("EPA_success").mean(),
            early_downs=pl.col("early_down").sum(),
            early_down_pass_rate=pl.col("pass").mean(),
            early_down_rush_rate=pl.col("rush").mean(),
            EPA_early_down=pl.col("EPA").sum(),
            EPA_early_down_per_play=pl.col("EPA").mean(),
            early_down_first_down=pl.col("first_down_created").sum(),
            early_down_first_down_rate=pl.col("first_down_created").mean(),
        ),
        _situation_split(early, "pass", "early_down_pass", "EPA_success_early_down_pass"),
        _situation_split(early, "rush", "early_down_rush", "EPA_success_early_down_rush"),
        _situation_totals(
            middle,
            middle_8=pl.col("middle_8").sum(),
            middle_8_pass_rate=pl.col("pass").mean(),
            middle_8_rush_rate=pl.col("rush").mean(),
            EPA_middle_8=pl.col("EPA").sum(),
            EPA_middle_8_per_play=pl.col("EPA").mean(),
            EPA_middle_8_success=pl.col("EPA_success").sum(),
            EPA_middle_8_success_rate=pl.col("EPA_success").mean(),
        ),
        _situation_split(middle, "pass", "middle_8_pass", "EPA_middle_8_success_pass"),
        _situation_split(middle, "rush", "middle_8_rush", "EPA_middle_8_success_rush"),
        _situation_totals(
            scrimmage.filter(pl.col("late_down") == True),
            EPA_success_late_down=pl.col("EPA_success_late_down").sum(),
            EPA_success_late_down_pass=pl.col("EPA_success_late_down_pass").sum(),
            EPA_success_late_down_rush=pl.col("EPA_success_late_down_rush").sum(),
            late_downs=pl.col("late_down").sum(),
            late_down_pass=pl.col("late_down_pass").sum(),
            late_down_rush=pl.col("late_down_rush").sum(),
            EPA_late_down=pl.col("EPA").sum(),
            EPA_late_down_per_play=pl.col("EPA").mean(),
            EPA_success_late_down_rate=pl.col("EPA_success_late_down").mean(),
            EPA_success_late_down_pass_rate=late_pass_rate,
            EPA_success_late_down_rush_rate=late_rush_rate,
            late_down_pass_rate=pl.col("late_down_pass").mean(),
            late_down_rush_rate=pl.col("late_down_rush").mean(),
        ),
        _down_type_box(scrimmage, "standard_down"),
        _down_type_box(scrimmage, "passing_down"),
    ]
    return reduce(lambda left, right: left.join(right, on="pos_team", how="full", coalesce=True), sections)
