"""Run and win expectancy by era, from Retrosheet's play-by-play.

The same run won more games in 1968 than in 2000. The tables here are the ones of
:mod:`sportsdataverse.mlb.mlb_run_expectancy` and :mod:`sportsdataverse.mlb.mlb_win_expectancy`, made for each era of
the game from every regular-season plate appearance (PA) Retrosheet has, Negro Leagues included.

* :func:`mlb_retrosheet_run_expectancy` and :func:`mlb_retrosheet_win_expectancy` read counts that ship with the
  package, so they need no download, and take any eras.
* :func:`mlb_retrosheet_base_out_states` turns Retrosheet's plays into one row per PA, in the columns the other
  models here read.
* :func:`mlb_retrosheet_play_values` values each of those PAs in runs and in wins, against its own era.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties may
contact Retrosheet at "www.retrosheet.org".
"""

from __future__ import annotations

import io
from collections.abc import Mapping
from functools import lru_cache
from importlib import resources
from itertools import pairwise
from typing import TYPE_CHECKING

import numpy as np
import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.mlb import _win_expectancy_model as _we

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "MLB_RUN_ERAS",
    "mlb_retrosheet_base_out_states",
    "mlb_retrosheet_play_values",
    "mlb_retrosheet_run_expectancy",
    "mlb_retrosheet_win_expectancy",
]

#: The eras used unless others are given: first and last season of each. Retrosheet has regular-season
#: plays from 1907.
MLB_RUN_ERAS: dict[str, tuple[int, int]] = {
    "1907-1919": (1907, 1919),
    "1920-1941": (1920, 1941),
    "1942-1960": (1942, 1960),
    "1961-1968": (1961, 1968),
    "1969-1976": (1969, 1976),
    "1977-1992": (1977, 1992),
    "1993-2009": (1993, 2009),
    "2010-2022": (2010, 2022),
    "2023-2026": (2023, 2026),
}

Eras = Mapping[str, tuple[int, int]]

#: How many PAs of all eras together stand behind each base-out state of one era. See
#: ``tools/build_retrosheet_run_counts.py --fit``.
_PRIOR_WEIGHT = 3_000.0
_REGULATION = 9
_MAX_LEAD = 10
_HALF = ["game_id", "inning", "half"]

_STATES_SCHEMA = {
    "game_id": pl.Utf8,
    "season": pl.Int64,
    "inning": pl.Int64,
    "half": pl.Utf8,
    "at_bat_index": pl.Int64,
    "base_state": pl.Utf8,
    "outs_start": pl.Int64,
    "runs_on_play": pl.Int64,
    "runs_rest_of_inning": pl.Int64,
    "score_diff": pl.Int64,
    "scheduled_innings": pl.Int64,
    "batter": pl.Utf8,
    "pitcher": pl.Utf8,
}
_VALUES_SCHEMA = {
    **_STATES_SCHEMA,
    "era": pl.Utf8,
    "re_start": pl.Float64,
    "re_end": pl.Float64,
    "re24": pl.Float64,
    "home_win_exp": pl.Float64,
    "delta_home_win_exp": pl.Float64,
    "bat_wpa": pl.Float64,
}
_RUNS_SCHEMA = {
    "era": pl.Utf8,
    "first_season": pl.Int64,
    "last_season": pl.Int64,
    "base_state": pl.Utf8,
    "outs": pl.Int64,
    "re": pl.Float64,
    "n": pl.Int64,
}
_WINS_SCHEMA = {
    "era": pl.Utf8,
    "inning": pl.Int64,
    "half": pl.Utf8,
    "automatic_runner": pl.Boolean,
    "base_state": pl.Utf8,
    "outs": pl.Int64,
    "score_diff": pl.Int64,
    "home_win_exp": pl.Float64,
}
_COUNTS_SCHEMA = {
    "season": pl.Int64,
    "base_state": pl.Utf8,
    "outs": pl.Int64,
    "runs": pl.Int64,
    "n": pl.Int64,
}


def _output(frame: pl.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    if not return_as_pandas:
        return frame
    pandas: pd.DataFrame = _rt._as_pandas(frame)
    return pandas


@lru_cache(maxsize=1)
def _bundled_counts() -> pl.DataFrame:
    """PAs by season, base-out state and runs to the end of the half, from the package's own file."""
    path = resources.files("sportsdataverse.mlb") / "data" / "mlb_retrosheet_run_counts.parquet"
    return pl.read_parquet(io.BytesIO(path.read_bytes()))


def _season_counts(states: pl.DataFrame) -> pl.DataFrame:
    """``states`` counted by season, base-out state and runs to the end of the half.

    The bottom of the last scheduled inning and of every extra one is left out: a walk-off cuts it short.
    """
    whole = pl.col("half").eq("top") | (pl.col("inning") < pl.col("scheduled_innings"))
    return (
        states.filter(whole)
        .group_by("season", "base_state", outs=pl.col("outs_start"), runs=pl.col("runs_rest_of_inning"))
        .agg(n=pl.len().cast(pl.Int64))
        .select(list(_COUNTS_SCHEMA))
        .sort("season", "outs", "base_state", "runs")
    )


def _check_eras(eras: Eras | None) -> Eras:
    """Reject overlaps between inclusive ranges. Seasons in gaps have no era and no play values."""
    chosen = MLB_RUN_ERAS if eras is None else eras
    if not chosen:
        raise ValueError("eras is empty")
    spans = sorted((first, last, name) for name, (first, last) in chosen.items())
    for first, last, name in spans:
        if first > last:
            raise ValueError(f"era {name!r} ends ({last}) before it starts ({first})")
    for (_, last, name), (first, _, following) in pairwise(spans):
        if first <= last:
            raise ValueError(f"eras {name!r} and {following!r} share the season {first}")
    return chosen


def _era_of(season: pl.Expr, eras: Eras) -> pl.Expr:
    out = pl.lit(None, dtype=pl.Utf8)
    for name, (first, last) in eras.items():
        out = pl.when(season.is_between(first, last)).then(pl.lit(name)).otherwise(out)
    return out


def _count_matrix(rows: pl.DataFrame) -> np.ndarray:
    matrix = np.zeros((len(_we.BASE_STATES) * 3, _we.MAX_RUNS + 1))
    index = _we.state_index(rows.rename({"outs": "outs_start"}))
    runs = np.clip(rows["runs"].to_numpy(), 0, _we.MAX_RUNS)
    np.add.at(matrix, (index[index >= 0], runs[index >= 0]), rows["n"].to_numpy()[index >= 0])
    return matrix


def _era_distributions(eras: Eras, states: pl.DataFrame | None) -> dict[str, np.ndarray]:
    """P(runs to the end of the half | base-out state) in each era that has PAs, steadied by all eras together."""
    counts = _bundled_counts() if states is None else _season_counts(states)
    prior = _count_matrix(_bundled_counts())
    out = {}
    for name, (first, last) in eras.items():
        rows = counts.filter(pl.col("season").is_between(first, last))
        if rows.height:
            out[name] = _we.run_distributions(_count_matrix(rows), prior, _PRIOR_WEIGHT)
    return out


def mlb_retrosheet_base_out_states(
    plays: pl.DataFrame,
    games: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per plate appearance (PA) from Retrosheet's plays: the situation before it and the runs after it.

    The columns are those of :func:`sportsdataverse.mlb.mlb_run_expectancy.pbp_base_out_states`, which reads MLB's own
    play-by-play from 2000 on, so its output and this one go into the same models. A steal, wild pitch or pickoff
    belongs to the PA it happened in, and a PA the inning ended on (a runner caught stealing) counts as one.

    Args:
        plays (pl.DataFrame): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_plays`.
        games (pl.DataFrame | None): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_games`, for the games
            not scheduled for 9 innings (the 7-inning doubleheaders of 2020 and 2021). Without it every game is
            taken as 9.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per PA, in game order within ``game_id``.

        | col_name | type | description |
        |:---|:---|:---|
        | game_id | Utf8 | Retrosheet game id (BOS197510210). |
        | season | Int64 | Season of the game. |
        | inning | Int64 | Inning the PA was in. |
        | half | Utf8 | ``top`` or ``bottom``: the team that bats first, or the one that bats last. |
        | at_bat_index | Int64 | The PA's place in the game, from 0. |
        | base_state | Utf8 | Bases taken before the PA (``1_3`` is runners on first and third). |
        | outs_start | Int64 | Outs before the PA. |
        | runs_on_play | Int64 | Runs scored during the PA. |
        | runs_rest_of_inning | Int64 | Runs scored from the PA to the end of the half-inning. |
        | score_diff | Int64 | Score before the PA: the team that bats last, less the team that bats first. |
        | scheduled_innings | Int64 | Innings the game was scheduled for. |
        | batter | Utf8 | Retrosheet id of the last batter of the PA. |
        | pitcher | Utf8 | Retrosheet id of the last pitcher of the PA. |

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_retrosheet_plays, mlb_retrosheet_base_out_states
            states = mlb_retrosheet_base_out_states(load_mlb_retrosheet_plays(1975))

        With the scheduled length of each game::

            from sportsdataverse.mlb import load_mlb_retrosheet_games
            states = mlb_retrosheet_base_out_states(load_mlb_retrosheet_plays(2021), load_mlb_retrosheet_games(2021))

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/plays.html
    """
    if plays.height == 0:
        return _output(pl.DataFrame(schema=_STATES_SCHEMA), return_as_pandas)
    season = pl.col("season") if "season" in plays.columns else pl.col("gid").str.slice(3, 4).cast(pl.Int64)
    taken = [
        pl.when(pl.col(f"br{base}_pre").is_null()).then(pl.lit("_")).otherwise(pl.lit(str(base))) for base in (1, 2, 3)
    ]
    # The home team batted first in 1,262 games, so "last to bat" is the half's team, not the home team.
    lead = pl.col("score_h") - pl.col("score_v")
    rows = plays.sort("gid", "pn").select(
        season.alias("season"),
        "inning",
        "pn",
        "runs",
        "batter",
        "pitcher",
        game_id=pl.col("gid"),
        half=pl.when(pl.col("top_bot") == 1).then(pl.lit("bottom")).otherwise(pl.lit("top")),
        base_state=pl.concat_str(taken),
        outs_start=pl.col("outs_pre"),
        score_diff=pl.when(pl.col("top_bot") == pl.col("vis_home")).then(lead).otherwise(-lead),
        # A PA ends with the row that has pa = 1, so the rows before it are its own.
        pa=(pl.col("pa").cum_sum() - pl.col("pa")).over("gid", "inning", "top_bot"),
        # NP is a substitution, not a play: a half-inning's last rows can be nothing else.
        happened=pl.col("event") != "NP",
    )
    pas = (
        rows.group_by(*_HALF, "pa", maintain_order=True)
        .agg(
            pl.col("season", "base_state", "outs_start", "score_diff").first(),
            pl.col("batter", "pitcher").last(),
            pl.col("happened").any(),
            runs_on_play=pl.col("runs").sum(),
        )
        .filter(pl.col("happened"))
        .with_columns(
            at_bat_index=pl.int_range(pl.len()).over("game_id"),
            runs_rest_of_inning=pl.col("runs_on_play").cum_sum(reverse=True).over(_HALF),
        )
    )
    return _output(_with_scheduled(pas, games).select(list(_STATES_SCHEMA)), return_as_pandas)


def _with_scheduled(pas: pl.DataFrame, games: pl.DataFrame | None) -> pl.DataFrame:
    if games is None:
        return pas.with_columns(scheduled_innings=pl.lit(_REGULATION, dtype=pl.Int64))
    lengths = games.select(game_id=pl.col("gid"), scheduled_innings=pl.col("innings").cast(pl.Int64))
    lengths = lengths.unique("game_id", keep="last")
    return pas.join(lengths, on="game_id", how="left", maintain_order="left").with_columns(
        pl.col("scheduled_innings").fill_null(_REGULATION)
    )


def mlb_retrosheet_run_expectancy(
    eras: Eras | None = None,
    *,
    states: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Runs a team still scores in the half-inning from each of the 24 base-out states, in each era since 1907.

    This is the matrix of :func:`sportsdataverse.mlb.mlb_run_expectancy.mlb_run_expectancy_matrix` for any span of
    seasons, with no download: the package carries the count of every regular-season plate appearance (PA) in
    Retrosheet's play-by-play, by season. The bottom of the last scheduled inning and of every extra one is left out,
    because a walk-off cuts it short.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org". Show that notice (``RETROSHEET_NOTICE``) with anything you publish
    from this data.

    Args:
        eras (Mapping[str, tuple[int, int]] | None): First and last season of each era, by name, such as
            ``{"deadball": (1907, 1919)}``. One season is ``{"1968": (1968, 1968)}``. Eras can't overlap, and the
            seasons between them are left out. Default :data:`MLB_RUN_ERAS`.
        states (pl.DataFrame | None): Output of :func:`mlb_retrosheet_base_out_states`, to count those PAs instead of
            the ones in the package (one league, say, or the postseason).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per era, base state and number of outs seen. An era with no PAs has no rows.

        | col_name | type | description |
        |:---|:---|:---|
        | era | Utf8 | Name of the era. |
        | first_season | Int64 | First season of the era. |
        | last_season | Int64 | Last season of the era. |
        | base_state | Utf8 | Bases taken before the PA (``1_3`` is runners on first and third). |
        | outs | Int64 | Outs before the PA. |
        | re | Float64 | Mean runs scored from there to the end of the half-inning. |
        | n | Int64 | PAs counted. |

    Raises:
        ValueError: ``eras`` is empty, or has an era that ends before it starts or overlaps another.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_retrosheet_run_expectancy
            table = mlb_retrosheet_run_expectancy()

        The year of the pitcher against the steroid era::

            two = mlb_retrosheet_run_expectancy({"1968": (1968, 1968), "2000": (2000, 2000)})
            two.pivot("era", index=["base_state", "outs"], values="re")

    See Also:
        * `Retrosheet`_ -- the plays the counts come from

    .. _Retrosheet: https://www.retrosheet.org/downloads/plays.html
    """
    chosen = _check_eras(eras)
    counts = _bundled_counts() if states is None else _season_counts(states)
    spans = pl.DataFrame(
        [(name, first, last) for name, (first, last) in chosen.items()],
        schema=dict(list(_RUNS_SCHEMA.items())[:3]),
        orient="row",
    )
    out = (
        counts.with_columns(era=_era_of(pl.col("season"), chosen))
        .drop_nulls("era")
        .group_by("era", "base_state", "outs")
        .agg(re=(pl.col("runs") * pl.col("n")).sum() / pl.col("n").sum(), n=pl.col("n").sum())
        .join(spans, on="era")
        .select(list(_RUNS_SCHEMA))
        .sort("first_season", "outs", "base_state")
    )
    return _output(out, return_as_pandas)


def mlb_retrosheet_win_expectancy(
    eras: Eras | None = None,
    *,
    states: pl.DataFrame | None = None,
    scheduled_innings: int = 9,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Chance of winning from every inning, score, base state and number of outs, in each era since 1907.

    The same lead is safer in a low-scoring era. As in
    :func:`sportsdataverse.mlb.mlb_win_expectancy.mlb_win_expectancy`, the two teams are equal: the runs each
    half-inning still yields follow the era's own distribution, and the rest of the game is played out from there.
    Home-field advantage is left out, so a game starts at 0.5. The counts ship with the package, so there is no
    download.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org". Show that notice (``RETROSHEET_NOTICE``) with anything you publish
    from this data.

    Args:
        eras (Mapping[str, tuple[int, int]] | None): First and last season of each era, by name. Default
            :data:`MLB_RUN_ERAS`. A single season works, but leans on all eras together in its rarest states.
        states (pl.DataFrame | None): Output of :func:`mlb_retrosheet_base_out_states`, to count those plate
            appearances instead of the ones in the package.
        scheduled_innings (int): Length of the game: 9, or 7 for a doubleheader of 2020 or 2021.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per era and situation, for leads of up to 10 runs.

        | col_name | type | description |
        |:---|:---|:---|
        | era | Utf8 | Name of the era. |
        | inning | Int64 | Inning; one more than ``scheduled_innings`` stands for every extra inning. |
        | half | Utf8 | ``top`` or ``bottom``. |
        | automatic_runner | Boolean | Extra innings only: whether each half opens with a runner on second (from 2020). |
        | base_state | Utf8 | Bases taken (``1_3`` is runners on first and third). |
        | outs | Int64 | Outs. |
        | score_diff | Int64 | Score: the team that bats last, less the team that bats first. |
        | home_win_exp | Float64 | Chance that the team that bats last wins. |

    Raises:
        ValueError: ``eras`` is empty, or has an era that ends before it starts or overlaps another, or
            ``scheduled_innings`` is below 1.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_retrosheet_win_expectancy
            table = mlb_retrosheet_win_expectancy()

        A two-run lead going to the bottom of the ninth, era by era::

            import polars as pl
            table.filter(
                pl.col("inning") == 9, pl.col("half") == "bottom", pl.col("base_state") == "___",
                pl.col("outs") == 0, pl.col("score_diff") == -2,
            )

    See Also:
        * `Retrosheet`_ -- the plays the counts come from

    .. _Retrosheet: https://www.retrosheet.org/downloads/plays.html
    """
    chosen = _check_eras(eras)
    if scheduled_innings < 1:
        raise ValueError(f"scheduled_innings must be at least 1, got {scheduled_innings}")
    grids = {
        name: _we.win_expectancy_grid(dist, scheduled_innings)
        for name, dist in _era_distributions(chosen, states).items()
    }
    frames = [
        _grid_frame(grid, scheduled_innings).select(pl.lit(name).alias("era"), pl.all()) for name, grid in grids.items()
    ]
    out = pl.concat(frames) if frames else pl.DataFrame(schema=_WINS_SCHEMA)
    return _output(out.select(list(_WINS_SCHEMA)), return_as_pandas)


def _grid_frame(grid: np.ndarray, innings: int) -> pl.DataFrame:
    """A win expectancy grid as rows, cut to leads of up to ``_MAX_LEAD`` runs."""
    middle = grid.shape[3] // 2
    cut = grid[:, :, :, middle - _MAX_LEAD : middle + _MAX_LEAD + 1]
    level, half, state, lead = (axis.ravel() for axis in np.indices(cut.shape))
    return pl.DataFrame(
        {
            "inning": np.where(level < innings, innings - level, innings + 1),
            "half": np.where(half == 1, "bottom", "top"),
            "automatic_runner": level == innings + 1,
            "base_state": np.array(_we.BASE_STATES)[state // 3],
            "outs": state % 3,
            "score_diff": lead - _MAX_LEAD,
            # Summed chances can pass 1 by a rounding error.
            "home_win_exp": np.minimum(cut.ravel(), 1.0),
        }
    ).sort("inning", "automatic_runner", pl.col("half") == "bottom", "outs", "base_state", "score_diff")


def mlb_retrosheet_play_values(
    plays: pl.DataFrame,
    games: pl.DataFrame | None = None,
    eras: Eras | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Runs and win probability each plate appearance (PA) added, against the run environment of its own era.

    ``re24`` is the runs scored in the PA plus the change in run expectancy; ``bat_wpa`` is the change in the chance of
    winning, for the team at bat. Both use the era tables of :func:`mlb_retrosheet_run_expectancy` and
    :func:`mlb_retrosheet_win_expectancy`, so an average home run of 1968 adds more win probability than one of 2000,
    though not more runs.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org". Show that notice (``RETROSHEET_NOTICE``) with anything you publish
    from this data.

    Args:
        plays (pl.DataFrame): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_plays`. The PAs are valued with
            the tables in the package, so one game is enough.
        games (pl.DataFrame | None): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_games`, for the games
            not scheduled for 9 innings. Without it every game is taken as 9.
        eras (Mapping[str, tuple[int, int]] | None): First and last season of each era, by name. Default
            :data:`MLB_RUN_ERAS`. A PA outside every era has null values.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per PA, in game order within ``game_id``: the columns of
        :func:`mlb_retrosheet_base_out_states`, and these.

        | col_name | type | description |
        |:---|:---|:---|
        | era | Utf8 | Era whose tables value the PA. |
        | re_start | Float64 | Run expectancy before the PA. |
        | re_end | Float64 | Run expectancy after it: 0 when it ends the half-inning. |
        | re24 | Float64 | ``runs_on_play + re_end - re_start``. |
        | home_win_exp | Float64 | Chance, before the PA, that the team that bats last wins. |
        | delta_home_win_exp | Float64 | How much the PA changed it. A game's rows add up to its result less 0.5. |
        | bat_wpa | Float64 | The same change for the team at bat. |

    Raises:
        ValueError: ``eras`` is empty, or has an era that ends before it starts or overlaps another.

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_retrosheet_plays, mlb_retrosheet_play_values
            values = mlb_retrosheet_play_values(load_mlb_retrosheet_plays(1975))

        The biggest swings of the 1975 World Series' sixth game::

            import polars as pl
            values.filter(pl.col("game_id") == "BOS197510210").sort("bat_wpa", descending=True).head()

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/plays.html
    """
    chosen = _check_eras(eras)
    states = mlb_retrosheet_base_out_states(plays, games)
    if states.height == 0:
        return _output(pl.DataFrame(schema=_VALUES_SCHEMA), return_as_pandas)
    table = mlb_retrosheet_run_expectancy(chosen).select("era", "base_state", outs_start="outs", re_start="re")
    valued = (
        states.with_columns(era=_era_of(pl.col("season"), chosen))
        .join(table, on=["era", "base_state", "outs_start"], how="left", maintain_order="left")
        .with_columns(_home_win_exp(states, chosen))
    )
    batting = pl.when(pl.col("half") == "bottom").then(1).otherwise(-1)
    final = pl.col("score_diff") + batting * pl.col("runs_on_play")
    result = pl.when(final > 0).then(1.0).when(final < 0).then(0.0).otherwise(0.5)
    after = pl.col("home_win_exp").shift(-1).over("game_id")
    last = pl.col("at_bat_index") == pl.col("at_bat_index").max().over("game_id")
    half_ends = pl.col("at_bat_index") == pl.col("at_bat_index").max().over(_HALF)
    out = valued.with_columns(
        re_end=pl.when(half_ends & pl.col("re_start").is_not_null())
        .then(0.0)
        .otherwise(pl.col("re_start").shift(-1).over(_HALF)),
        delta_home_win_exp=pl.when(last).then(result).otherwise(after) - pl.col("home_win_exp"),
    ).with_columns(
        re24=pl.col("runs_on_play") + pl.col("re_end") - pl.col("re_start"),
        bat_wpa=batting * pl.col("delta_home_win_exp"),
    )
    return _output(out.select(list(_VALUES_SCHEMA)), return_as_pandas)


def _home_win_exp(states: pl.DataFrame, eras: Eras) -> pl.Series:
    """Chance that the team that bats last wins, before each PA, by its era's grid; null outside the eras."""
    era = states.select(era=_era_of(pl.col("season"), eras))["era"]
    innings, inning = states["scheduled_innings"].to_numpy(), states["inning"].to_numpy()
    lead = states["score_diff"].to_numpy()
    half = (states["half"] == "bottom").to_numpy().astype(np.int64)
    state = _we.state_index(states)
    runner = _we._automatic_runner(states).to_numpy()
    out = np.full(states.height, np.nan)
    for name, dist in _era_distributions(eras, None).items():
        of_era = (era == name).fill_null(False).to_numpy()
        for n in np.unique(innings[of_era]):
            grid = _we.win_expectancy_grid(dist, int(n))
            middle = grid.shape[3] // 2
            rows = of_era & (innings == n) & (state >= 0)
            level = np.where(inning <= n, n - inning, n + runner)
            at = np.clip(lead + middle, 0, grid.shape[3] - 1)
            out[rows] = np.minimum(grid[level[rows], half[rows], state[rows], at[rows]], 1.0)
    return pl.Series("home_win_exp", out).fill_nan(None)
