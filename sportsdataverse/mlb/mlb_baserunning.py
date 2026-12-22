"""Baserunning value (T6.3, model (4)) -- extra bases taken above expected.

Owns :func:`advancement_opportunities` (opportunity + outcome extraction from
Statcast search pre-play base-occupancy columns) and
:func:`mlb_baserunning_value` (the public entry point).

**Where the outcomes come from.** Advancement opportunities are read from
:func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search`'s
``on_1b``/``on_2b``/``on_3b`` columns, not from ``mlb_pbp`` (statsapi), so the
whole T6.3 spine stays on one data source. A runner's base after a play is the
base he holds on the *first pitch* of the next plate appearance of the same
half inning. A runner who is no longer on base either scored (the play's runs
go to the lead runners first) or was put out. When the play ended the half
inning there is no next pitch to read: the runs still say who scored, and
``des`` ("... out at home") says who was put out. Against StatsAPI's own runner
records for 2021 to 2024 the outcomes agree on 99.4% to 99.6% of each season's plays.

**The baseline.** By default a runner is compared with an average runner in the
same spot (play type, two outs or not, the fielder who had the ball, how far it
was hit), which is how Savant values extra bases. Pass a sprint-speed board and
he is compared with runners of his own speed instead: that takes speed out of
the value, so it is a measure of judgement and does not track Savant's board.
Being put out costs :data:`sportsdataverse.mlb.mlb_run_values.RUN_VALUES`
``"cs"`` and a base taken earns ``"extra_base"``; a first-class value would need
the full base-*and*-out transition (see :mod:`sportsdataverse.mlb.mlb_run_expectancy`).

Stolen bases are not in this value: see :func:`sportsdataverse.mlb.mlb_stolen_base.mlb_stolen_base_value`.

See Also:
    * `baseballr`_ -- R sibling package for MLB sabermetrics.
    * Baseball Savant baserunning run-value leaderboard -- concurrent-validity
      oracle, on its extra-base column ``runner_runs_xb``
      (:func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_baserunning_run_value`).

    .. _baseballr: https://baseballr.sportsdataverse.org
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Optional, Union

import polars as pl

from sportsdataverse.mlb.mlb_run_values import RUN_VALUES

if TYPE_CHECKING:
    import pandas as pd

_OPP_SCHEMA = {
    "game_pk": pl.Int64,
    "at_bat_number": pl.Int64,
    "runner_id": pl.Utf8,
    "opp_type": pl.Utf8,
    "outcome": pl.Utf8,
    "took_extra": pl.Int8,
    "outs": pl.Int64,
    "hit_location": pl.Int64,
    "hit_distance_sc": pl.Float64,
}

_VALUE_SCHEMA = {
    "runner_id": pl.Utf8,
    "opportunities": pl.Int64,
    "outs_on_bases": pl.Int64,
    "extra_bases_above_expected": pl.Float64,
    "baserunning_runs": pl.Float64,
}

_PA_KEY = ("game_pk", "at_bat_number")
_BASES = ("on_1b", "on_2b", "on_3b")
_HALF = ("inning", "inning_topbot")
_REQUIRED_COLS = (
    "game_pk",
    "at_bat_number",
    "pitch_number",
    "batter",
    *_BASES,
    *_HALF,
    "outs_when_up",
    "bat_score",
    "post_bat_score",
    "events",
    "des",
    "bb_type",
    "hit_location",
    "hit_distance_sc",
)

#: Average-runner baseline: hit-distance bin in feet, and the number of average plays each
#: cell is pulled toward (the mean of its play type and two-out state). One value of each was
#: tried. The baseline itself, the six play types and the cost of an out were picked on the
#: 2021-2023 seasons, by mean Pearson with ``runner_runs`` of Savant's baserunning board
#: (0.79; the next best, without distance, 0.78; the sprint-speed baseline with none of them
#: 0.38). Scored once on 2024, held out: 0.77 (305 runners), and 0.76 with ``runner_runs_xb``
#: (180). Script: ``tools/models/mlb_fielding/baserunning_baseline.py``.
_DISTANCE_BIN = 25.0
_BASELINE_PRIOR_PLAYS = 20.0


def _same_runner(a: str, b: str) -> pl.Expr:
    return (pl.col(a) == pl.col(b)).fill_null(False)


def _left_bases(base: str) -> pl.Expr:
    """Whether the runner on ``base`` is on no base on the next pitch."""
    return pl.col(base).is_not_null() & ~pl.any_horizontal(_same_runner(base, f"next_{b}") for b in _BASES)


def _advancement_plays(events: pl.DataFrame) -> pl.DataFrame:
    """Pair each play with the next plate appearance and identify changes to the runners on base."""
    ids = [*_PA_KEY, "pitch_number", "batter", *_BASES, "outs_when_up", "bat_score", "post_bat_score", "hit_location"]
    pitches = events.select(_REQUIRED_COLS).with_columns(pl.col(ids).cast(pl.Int64)).sort([*_PA_KEY, "pitch_number"])
    # a steal or a wild pitch during the next plate appearance is not this play's doing,
    # so the bases after the play are the ones on that plate appearance's first pitch
    after = (
        pitches.unique(_PA_KEY, keep="first", maintain_order=True)
        .with_columns(pl.col("at_bat_number").shift(1).over("game_pk").alias("played"))
        .drop_nulls("played")
        .select("game_pk", pl.col("played").alias("at_bat_number"), pl.col(*_BASES, *_HALF).name.prefix("next_"))
    )
    plays = (
        pitches.filter(pl.col("events").is_not_null())
        .unique(_PA_KEY, keep="last", maintain_order=True)
        .join(after, on=_PA_KEY, how="left", maintain_order="left")
        .with_columns(
            pl.all_horizontal(pl.col(c) == pl.col(f"next_{c}") for c in _HALF).fill_null(False).alias("same_half"),
            (pl.col("post_bat_score") - pl.col("bat_score")).alias("runs"),
        )
    )

    came_in = pl.any_horizontal(
        pl.col(f"next_{b}").is_not_null()
        & ~pl.any_horizontal(_same_runner(f"next_{b}", before) for before in ("batter", *_BASES))
        for b in _BASES
    )
    return plays.with_columns(
        (pl.col("same_half") & came_in).alias("substituted"),
        # who could have scored ahead of each runner: all of them once the half inning is over
        *[
            pl.when("same_half")
            .then(_left_bases(b))
            .otherwise(pl.col(b).is_not_null())
            .cast(pl.Int64)
            .alias(f"ahead_{b}")
            for b in _BASES
        ],
    )


def advancement_opportunities(events: pl.DataFrame) -> pl.DataFrame:
    """Extract each runner's chance to take an extra base, and what came of it.

    One row per runner per play on which an extra base was there to take: a single with
    a runner on first or second, a double with a runner on first, or a ball caught by an
    outfielder in the air with fewer than two outs. See the module docstring for how the
    outcome is read. A play whose outcome the pitches cannot tell is left out: a pinch
    runner came in after it, or a walk-off hit ended the game first. That is about 1 play in 200.

    Args:
        events: Pitch-level frame, a
            :func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search`
            output. Filter it to the game types wanted.

    Returns:
        pl.DataFrame: one row per opportunity.

        | Column | Type | Description |
        |---|---|---|
        | game_pk | Int64 | MLB game id |
        | at_bat_number | Int64 | Plate appearance number in the game, from 1 |
        | runner_id | Utf8 | MLBAM id of the runner facing the advancement decision |
        | opp_type | Utf8 | ``first_to_third`` or ``second_to_home`` (single), ``first_to_home`` (double), ``tag_up`` (third to home), ``tag_up_second`` (second to third) or ``tag_up_first`` (first to second) |
        | outcome | Utf8 | ``advanced``, ``held`` or ``out`` |
        | took_extra | Int8 | 1 if the runner advanced the extra base, else 0 |
        | outs | Int64 | Outs before the play |
        | hit_location | Int64 | Position number of the first fielder to the ball |
        | hit_distance_sc | Float64 | Projected hit distance in feet |

    Raises:
        ValueError: if a non-empty ``events`` lacks a column the extraction needs.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_baserunning import advancement_opportunities
            opps = advancement_opportunities(pitches)
    """
    if events.height == 0:
        return pl.DataFrame(schema=_OPP_SCHEMA)
    lacking = [c for c in _REQUIRED_COLS if c not in events.columns]
    if lacking:
        raise ValueError(f"events lacks {lacking}; pass an mlb_statcast_search frame with all its columns")

    plays = _advancement_plays(events)
    single, double = pl.col("events") == "single", pl.col("events") == "double"
    caught = (
        pl.col("events").is_in(["field_out", "sac_fly", "double_play", "sac_fly_double_play"])
        & pl.col("bb_type").is_in(["fly_ball", "line_drive"])
        & (pl.col("hit_location") >= 7)
        & (pl.col("outs_when_up") < 2)
    )
    third = _same_runner("on_1b", "next_on_3b")
    chances = [
        # opp_type, runner's base, play, took the base and is still on, "out at", runners ahead of him
        ("first_to_third", "on_1b", single, third, "3rd", ["on_2b", "on_3b"]),
        ("second_to_home", "on_2b", single, pl.lit(False), "home", ["on_3b"]),
        ("first_to_home", "on_1b", double, pl.lit(False), "home", ["on_2b", "on_3b"]),
        ("tag_up", "on_3b", caught, pl.lit(False), "home", []),
        ("tag_up_second", "on_2b", caught, _same_runner("on_2b", "next_on_3b"), "3rd", ["on_3b"]),
        ("tag_up_first", "on_1b", caught, _same_runner("on_1b", "next_on_2b") | third, "2nd", ["on_2b", "on_3b"]),
    ]
    rows = []
    for opp_type, base, play, took_it, out_at, ahead in chances:
        scored = pl.col("runs") > pl.sum_horizontal(pl.lit(0), *[pl.col(f"ahead_{b}") for b in ahead])
        outcome = (
            pl.when(pl.col("same_half") & ~_left_bases(base))
            .then(pl.when(took_it).then(pl.lit("advanced")).otherwise(pl.lit("held")))
            .when(scored)
            .then(pl.lit("advanced"))
            .when(pl.col("des").str.contains(f"out at {out_at}").fill_null(False))
            .then(pl.lit("out"))
            .when("substituted")
            .then(None)
            .when("same_half")
            .then(pl.lit("out"))
            .when(pl.col("next_inning").is_not_null())
            .then(pl.lit("held"))
        )
        rows.append(
            plays.filter(pl.col(base).is_not_null() & play)
            .select(
                *_PA_KEY,
                pl.col(base).cast(pl.Utf8).alias("runner_id"),
                pl.lit(opp_type).alias("opp_type"),
                outcome.alias("outcome"),
                pl.col("outs_when_up").alias("outs"),
                "hit_location",
                pl.col("hit_distance_sc").cast(pl.Float64),
            )
            .drop_nulls("outcome")
        )
    return (
        pl.concat(rows)
        .with_columns((pl.col("outcome") == "advanced").cast(pl.Int8).alias("took_extra"))
        .select(list(_OPP_SCHEMA))
    )


def _sprint_speed_by_runner(sprint_speed: pl.DataFrame) -> pl.DataFrame:
    """``runner_id`` (Utf8) + ``sprint_speed`` from a sprint-speed frame keyed by ``runner_id`` or ``player_id``.

    The Savant leaderboard names the id ``player_id`` (Int64 from the wrapper, text in some exports).
    Every id is normalized to its integer digits, the form :func:`advancement_opportunities` reads from
    the pitches, so ``" 0677951"`` and ``677951`` meet ``"677951"``. A float id or a non-numeric one raises
    rather than silently matching no runner, and so does a runner listed twice. An empty frame (no
    leaderboard exists for the level, as in MiLB) gives an empty result.
    """
    if sprint_speed.height == 0:
        return pl.DataFrame(schema={"runner_id": pl.Utf8, "sprint_speed": pl.Float64})
    key = "runner_id" if "runner_id" in sprint_speed.columns else "player_id"
    if key not in sprint_speed.columns or "sprint_speed" not in sprint_speed.columns:
        raise ValueError(
            f"sprint_speed needs a runner_id or player_id column and sprint_speed; got {sprint_speed.columns}"
        )
    dtype = sprint_speed.schema[key]
    if dtype.is_float() or (isinstance(dtype, pl.Decimal) and (dtype.scale or 0) > 0):
        raise ValueError(f"sprint_speed.{key} is {dtype}; ids must be integers or text")
    sprint_speed = sprint_speed.filter(pl.col(key).is_not_null())  # a row with no id can't match a runner
    digits = pl.col(key).str.strip_chars() if dtype == pl.Utf8 else pl.col(key)
    try:
        out = sprint_speed.select(digits.cast(pl.Int64, strict=True).cast(pl.Utf8).alias("runner_id"), "sprint_speed")
    except pl.exceptions.InvalidOperationError as e:
        raise ValueError(f"sprint_speed.{key} holds ids that are not whole numbers: {e}") from e
    dupes = out.filter(pl.col("runner_id").is_duplicated())["runner_id"].unique().sort()
    if dupes.len():
        raise ValueError(
            f"sprint_speed lists {dupes.len()} runners more than once (e.g. {dupes[0]}); pass one season's board"
        )
    return out


def _expected_for_an_average_runner(opps: pl.DataFrame) -> pl.DataFrame:
    """Add ``expected_rate`` and ``expected_runs``: the mean of plays like this one, whoever ran.

    Each cell is pulled toward the mean of its play type and two-out state, which is what a play in a
    thin cell (or one with no hit location or distance) is mostly scored against.
    """
    state = ["opp_type", "two_outs"]
    cell = [*state, "hit_location", "distance_b"]
    k = _BASELINE_PRIOR_PLAYS
    return opps.with_columns(
        (pl.col("outs") == 2).alias("two_outs"),
        (pl.col("hit_distance_sc") / _DISTANCE_BIN).floor().cast(pl.Int64).alias("distance_b"),
    ).with_columns(
        ((pl.col(c).sum().over(cell) + k * pl.col(c).mean().over(state)) / (pl.len().over(cell) + k)).alias(name)
        for c, name in (("took_extra", "expected_rate"), ("runs", "expected_runs"))
    )


def _expected_for_own_speed(
    opps: pl.DataFrame, sprint_speed: pl.DataFrame, speed_bin: float, stacklevel: int
) -> pl.DataFrame:
    """Add ``expected_rate`` and ``expected_runs``: the mean of the play type among runners as fast as this one."""
    spd = _sprint_speed_by_runner(sprint_speed)
    assert opps.schema["runner_id"] == spd.schema["runner_id"], "runner_id dtype mismatch before sprint-speed join"
    joined = opps.join(spd, on="runner_id", how="left").with_columns(
        (pl.col("sprint_speed") / speed_bin).floor().cast(pl.Int64, strict=False).alias("speed_b")
    )
    if joined["sprint_speed"].null_count() == joined.height:
        why = (
            "no runner in the pitches has a speed on the sprint-speed board" if spd.height else "sprint_speed is empty"
        )
        warnings.warn(
            f"{why}: every runner is scored against a flat 0.5, not a rate for their speed. For MiLB, which has no "
            "board, leave sprint_speed out; for MLB, pass the pitches' season and check that both use MLBAM ids",
            UserWarning,
            stacklevel=stacklevel,
        )
    has_speed, like = pl.col("speed_b").is_not_null(), ["opp_type", "speed_b"]
    return joined.with_columns(
        pl.when(has_speed).then(pl.col("took_extra").mean().over(like)).otherwise(0.5).alias("expected_rate"),
        pl.when(has_speed)
        .then(pl.col("runs").mean().over(like))
        .otherwise(0.5 * RUN_VALUES["extra_base"])
        .alias("expected_runs"),
    )


def _advancement_runs() -> pl.Expr:
    """Credit an extra base, charge an out and give a hold zero runs."""
    return (
        pl.when(pl.col("outcome") == "advanced")
        .then(RUN_VALUES["extra_base"])
        .when(pl.col("outcome") == "out")
        .then(RUN_VALUES["cs"])
        .otherwise(0.0)
        .alias("runs")
    )


def mlb_baserunning_value(
    events: Union[pl.DataFrame, pd.DataFrame],
    sprint_speed: Optional[Union[pl.DataFrame, pd.DataFrame]] = None,
    *,
    speed_bin: float = 1.0,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Per-runner baserunning runs from extra bases taken above expected.

    Each opportunity is worth ``RUN_VALUES["extra_base"]`` if the runner took the base,
    ``RUN_VALUES["cs"]`` if he was put out and 0 if he held, less the average of the plays he
    is compared with, fitted on the same ``events`` (each runner's own plays included).

    Without ``sprint_speed`` those are plays like it by any runner, so a fast runner gets credit
    for his speed. This is the value to set beside Savant: over the full 2024 season it correlates
    0.76 with ``runner_runs_xb`` of the baserunning run-value leaderboard (180 runners).
    With ``sprint_speed`` they are the plays of runners as fast as he is, so what is left is how
    well he uses his speed; that version is not meant to match Savant (0.39 on the same runners).
    Stolen bases are not included, and Savant's ``runner_runs_tot`` does include them.

    Args:
        events: Pitch-level frame passed to
            :func:`advancement_opportunities`. MiLB feeds run through the
            same function; Savant has no MiLB sprint-speed board, so leave ``sprint_speed`` out.
        sprint_speed: Leave out to compare with an average runner. To compare with runners of the
            same speed, a
            :func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_sprint_speed`
            frame as returned, polars or pandas: its ``player_id`` (integer or text) is the runner's MLBAM
            id; a ``runner_id`` column, if present, is used instead. Either way the ids are normalized
            to their digits and checked (non-numeric, fractional or duplicate ids raise; rows with no id
            are dropped). Plus ``sprint_speed`` (ft/sec). A runner who is not on the board is scored
            against a flat 0.5; when that is every runner (an empty board, or one from the wrong
            season) the call warns.
        speed_bin: Bin width (ft/sec) for the sprint-speed bucket. Defaults
            to ``1.0``. Only used with ``sprint_speed``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: one row per runner.

        | Column | Type | Description |
        |---|---|---|
        | runner_id | Utf8 | Runner MLBAM id |
        | opportunities | Int64 | Advancement opportunities faced |
        | outs_on_bases | Int64 | Opportunities on which the runner was put out |
        | extra_bases_above_expected | Float64 | Sum of (took_extra - expected rate) |
        | baserunning_runs | Float64 | Runs from bases taken and outs made, above expected |

    Raises:
        ValueError: if ``events`` lacks a column :func:`advancement_opportunities` needs, or the
            ids of ``sprint_speed`` can't be matched to runners.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_baserunning import mlb_baserunning_value
            baserunning = mlb_baserunning_value(pitches)

        Against runners of the same speed::

            judgement = mlb_baserunning_value(pitches, sprint_speed)

    See Also:
        * `baseballr`_ -- R sibling package for MLB sabermetrics.
        * Baseball Savant baserunning run-value leaderboard -- concurrent-validity oracle.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    if type(events).__module__.split(".")[0] == "pandas":
        events = pl.from_pandas(events)
    if type(sprint_speed).__module__.split(".")[0] == "pandas":
        sprint_speed = pl.from_pandas(sprint_speed)
    opps = advancement_opportunities(events)
    if opps.height == 0:
        out = pl.DataFrame(schema=_VALUE_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    opps = opps.with_columns(_advancement_runs())
    if sprint_speed is None:
        scored = _expected_for_an_average_runner(opps)
    else:
        scored = _expected_for_own_speed(opps, sprint_speed, speed_bin, stacklevel=3)
    out = (
        scored.group_by("runner_id")
        .agg(
            pl.len().cast(pl.Int64).alias("opportunities"),
            (pl.col("outcome") == "out").sum().cast(pl.Int64).alias("outs_on_bases"),
            (pl.col("took_extra") - pl.col("expected_rate")).sum().alias("extra_bases_above_expected"),
            (pl.col("runs") - pl.col("expected_runs")).sum().alias("baserunning_runs"),
        )
        .sort(["baserunning_runs", "runner_id"], descending=[True, False])  # ties: a stable order run to run
        .select(list(_VALUE_SCHEMA))
    )
    return out.to_pandas() if return_as_pandas else out
