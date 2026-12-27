"""MLB win-expectancy / WPA / leverage index (T6.4, model ②).

Built on the same base-out-state substrate as RE24
(:func:`sportsdataverse.mlb.mlb_run_expectancy.pbp_base_out_states`):

* :func:`mlb_win_expectancy` and :func:`mlb_win_probability_added` score each plate appearance from
  how many runs a half-inning still yields from its base-out state, played out to the end of the game
  between two equal teams.
* :func:`build_we_table` is the observed win rate by
  ``(inning_capped, half, base_state, outs_start, score_diff_bucket, scheduled_innings)``, and
  :func:`leverage_index` the empirical (Tango) leverage index on it. Extra innings (``inning_capped`` 10) and
  the seven-inning games of 2020 and 2021 have cells of their own. Most cells of a one-season table hold a
  handful of plate appearances: read ``n`` beside the rate, and don't difference two cells for a play's value.

See Also:
    * `baseballr`_ -- R sibling package for MLB sabermetrics.
    * Tango, Lichtman & Dolphin, *The Book* (2007) -- the empirical
      leverage-index definition this module implements.

    .. _baseballr: https://baseballr.sportsdataverse.org
"""

from __future__ import annotations

from typing import Optional, Union

import pandas as pd
import polars as pl

from sportsdataverse.mlb._win_expectancy_model import MLB_PRIOR_WEIGHT, add_home_win_exp
from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

_WE_KEY = ["inning_capped", "half", "base_state", "outs_start", "score_diff_bucket", "scheduled_innings"]
#: Innings a game is scheduled for when its results don't say.
_REGULATION = 9
#: ``inning_capped`` of every inning past the scheduled ones, whatever the game's length.
_EXTRA = _REGULATION + 1
_WE_TABLE_SCHEMA = {
    "inning_capped": pl.Int64,
    "half": pl.Utf8,
    "base_state": pl.Utf8,
    "outs_start": pl.Int64,
    "score_diff_bucket": pl.Int64,
    "scheduled_innings": pl.Int64,
    "home_win_exp": pl.Float64,
    "n": pl.Int64,
}
_WE_SCHEMA = {"game_id": pl.Utf8, "at_bat_index": pl.Int64, "half": pl.Utf8, "home_win_exp": pl.Float64}
_WPA_SCHEMA = {"game_id": pl.Utf8, "at_bat_index": pl.Int64, "wpa": pl.Float64}
_LI_SCHEMA = {**{k: v for k, v in _WE_TABLE_SCHEMA.items() if k != "home_win_exp"}, "leverage_index": pl.Float64}


def _inning_capped() -> pl.Expr:
    """The inning, or ``_EXTRA`` for one past the game's ``scheduled_innings``."""
    extra = pl.col("inning") > pl.col("scheduled_innings")
    return pl.when(extra).then(_EXTRA).otherwise(pl.col("inning")).cast(pl.Int64).alias("inning_capped")


def _bucket(states: pl.DataFrame, scheduled: Optional[pl.DataFrame] = None) -> pl.DataFrame:
    """``states`` with the :func:`build_we_table` key. ``scheduled`` is :func:`_scheduled` of the results."""
    if scheduled is None:
        states = states.with_columns(pl.lit(_REGULATION, dtype=pl.Int64).alias("scheduled_innings"))
    else:
        assert states.schema["game_id"] == scheduled.schema["game_id"], (
            f"game_id dtype mismatch: states={states.schema['game_id']} results={scheduled.schema['game_id']}"
        )
        states = states.join(
            scheduled.select("game_id", pl.col("scheduled_innings").cast(pl.Int64)),
            on="game_id",
            how="left",
            maintain_order="left",
        ).with_columns(pl.col("scheduled_innings").fill_null(_REGULATION))
    return states.with_columns(_inning_capped(), pl.col("score_diff").clip(-6, 6).alias("score_diff_bucket"))


def _innings_left() -> pl.Expr:
    """The inning of a nine-inning game with as many innings left: the 7th of seven is the 9th of nine."""
    shifted = pl.col("inning_capped") + _REGULATION - pl.col("scheduled_innings")
    return pl.when(pl.col("inning_capped") == _EXTRA).then(_EXTRA).otherwise(shifted).alias("inning_left")


def _one_result_per_game(results: pl.DataFrame) -> pl.DataFrame:
    """One row per ``game_id``: a suspended game listed on two schedule dates repeats its result row.

    A row without a final score (a postponed listing) is no result and is dropped.

    Raises:
        ValueError: Two rows for one game disagree on the score.
    """
    results = results.drop_nulls(["home_score", "away_score"])
    results = results.unique(subset=["game_id", "home_score", "away_score"], keep="first", maintain_order=True)
    clash = results.filter(pl.col("game_id").is_duplicated())["game_id"].unique().to_list()
    if clash:
        raise ValueError(f"results list conflicting final scores for game_id {clash[:5]}")
    return results


def build_we_table(states: pl.DataFrame, results: pl.DataFrame, *, laplace: float = 1.0) -> pl.DataFrame:
    """Empirical, Laplace-smoothed home win-expectancy table.

    Args:
        states: Output of :func:`pbp_base_out_states`.
        results: Game-level results with ``game_id`` (same dtype as
            ``states``), ``home_score``, ``away_score``. Optional
            ``scheduled_innings``: 7 for most doubleheader games of 2020
            and 2021; 9 where null or absent.
        laplace: Additive smoothing constant (default 1.0).

    Returns:
        pl.DataFrame: one row per observed state bucket; a bucket no plate
        appearance reached has no row. :func:`leverage_index` scores such a
        bucket with a logistic prior in ``score_diff_bucket``
        (``0.5 + 0.5 * tanh(0.4 * score_diff_bucket)``), not null.

        | Column | Type | Description |
        |---|---|---|
        | inning_capped | Int64 | Inning; 10 is every inning past ``scheduled_innings`` |
        | half | Utf8 | ``"top"`` or ``"bottom"`` |
        | base_state | Utf8 | 3-char base occupancy |
        | outs_start | Int64 | Outs before the play (0-2) |
        | score_diff_bucket | Int64 | home - away score, clipped to [-6, 6] |
        | scheduled_innings | Int64 | Innings the game was scheduled for: 9, or 7 |
        | home_win_exp | Float64 | Laplace-smoothed P(home wins \\| state) |
        | n | Int64 | Plate appearances observed in this bucket |

    Raises:
        ValueError: Two ``results`` rows for one game disagree on the score
            (a game listed twice with the same score counts once).

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states
            from sportsdataverse.mlb.mlb_win_expectancy import build_we_table
            states = pbp_base_out_states(pbp)
            table = build_we_table(states, results)
    """
    if states.height == 0 or results.height == 0:
        return pl.DataFrame(schema=_WE_TABLE_SCHEMA)
    assert states.schema["game_id"] == results.schema["game_id"], (
        f"game_id dtype mismatch: states={states.schema['game_id']} results={results.schema['game_id']}"
    )
    results = _one_result_per_game(results)
    home_won = results.select("game_id", (pl.col("home_score") > pl.col("away_score")).cast(pl.Int64).alias("home_won"))
    joined = _bucket(states, _scheduled(results)).join(home_won, on="game_id", how="inner")
    assert joined.height > 0, "no states matched a result row -- check game_id join key"
    return (
        joined.group_by(_WE_KEY)
        .agg(pl.col("home_won").sum().alias("wins"), pl.len().alias("n"))
        .with_columns(((pl.col("wins") + laplace * 0.5) / (pl.col("n") + laplace)).alias("home_win_exp"))
        .select(*_WE_KEY, "home_win_exp", "n")
    )


def _sparse_fallback(score_diff_bucket: pl.Expr) -> pl.Expr:
    """Monotone-in-score-diff logistic prior for state buckets with zero observations."""
    return (0.5 + 0.5 * (score_diff_bucket.cast(pl.Float64) * 0.4).tanh()).clip(0.0, 1.0)


def _lookup_we(bucketed: pl.DataFrame, we_table: pl.DataFrame) -> pl.DataFrame:
    """Each :func:`_bucket` state's ``home_win_exp`` in ``we_table``, or the sparse-cell prior.

    A seven-inning game is read as the nine-inning one with as many innings left, both ways: two short seasons
    of doubleheaders are too few games to difference cell by cell.
    """
    missing = [c for c in _WE_KEY if c not in we_table.columns]
    if missing:
        raise ValueError(f"we_table has no {missing}: build it again with build_we_table")
    for c in _WE_KEY:
        assert bucketed.schema[c] == we_table.schema[c], (
            f"{c} dtype mismatch: states={bucketed.schema[c]} we_table={we_table.schema[c]}"
        )
    key = ["inning_left", "half", "base_state", "outs_start", "score_diff_bucket"]
    by_innings_left = (
        we_table.with_columns(_innings_left())
        .group_by(key)
        .agg(((pl.col("home_win_exp") * pl.col("n")).sum() / pl.col("n").sum()).alias("home_win_exp"))
    )
    joined = bucketed.with_columns(_innings_left()).join(by_innings_left, on=key, how="left").drop("inning_left")
    return joined.with_columns(
        pl.when(pl.col("home_win_exp").is_null())
        .then(_sparse_fallback(pl.col("score_diff_bucket")))
        .otherwise(pl.col("home_win_exp"))
        .alias("home_win_exp")
    )


def _terminal_win_exp() -> pl.Expr:
    """The result as a win expectancy: 1.0 home win, 0.0 home loss, 0.5 for a game called tied."""
    diff = pl.col("home_score").cast(pl.Int64) - pl.col("away_score").cast(pl.Int64)
    return pl.when(diff > 0).then(1.0).when(diff < 0).then(0.0).otherwise(0.5).alias("home_win_exp")


def _scheduled(results: pl.DataFrame) -> pl.DataFrame | None:
    """``game_id`` and ``scheduled_innings`` when ``results`` carries that column."""
    if "scheduled_innings" not in results.columns:
        return None
    return results.select("game_id", "scheduled_innings").drop_nulls().unique("game_id", keep="first")


def mlb_win_expectancy(
    pbp: pl.DataFrame,
    results: pl.DataFrame,
    *,
    prior_weight: float = MLB_PRIOR_WEIGHT,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Home win expectancy before each plate appearance, between two equal teams.

    From the base-out state, the runs the half-inning still yields follow the distribution seen in ``pbp``
    (blended with MLB's 2015-2026 one); the innings left are played out from there. Both halves share the
    distribution, so every game starts at exactly 0.5, as in MLB's and Baseball Savant's published values:
    home-field advantage and team strength are left out.

    Args:
        pbp: Parsed ``mlb_play_by_play`` frame (see :func:`sportsdataverse.mlb.mlb_run_expectancy.pbp_base_out_states`).
        results: Game-level results (``game_id``, ``home_score``, ``away_score``) for the terminal rows.
            Optional ``scheduled_innings``: 7 for the doubleheaders of 2020 and 2021; 9 where null or absent.
        prior_weight: Plate appearances the MLB 2015-2026 run distribution counts for in each base-out
            state. The default suits any MLB sample, down to one game; lower it for a league that scores
            differently.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per plate appearance, **plus one terminal
        "game over" row per game** (``at_bat_index`` = last real PA's index
        + 1, ``home_win_exp`` the final outcome: 1.0 if home won, 0.0 if it
        lost, 0.5 for a game called tied), so that
        :func:`mlb_win_probability_added` can value the game's last PA (a
        walk-off). A game missing from ``results`` (or with a null score)
        is scored too, but gets no terminal row.

        | Column | Type | Description |
        |---|---|---|
        | game_id | Utf8 | Game identifier |
        | at_bat_index | Int64 | Game-global sequential PA index (last row is a synthetic terminal marker) |
        | half | Utf8 | ``"top"`` or ``"bottom"`` (offense side); the terminal row repeats the last real half |
        | home_win_exp | Float64 | P(home team wins \\| state before the play); 1.0/0.0/0.5 on the terminal row |

    Raises:
        ValueError: Two ``results`` rows for one game disagree on the score
            (a game listed twice with the same score counts once), or
            ``prior_weight`` is not positive.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_win_expectancy import mlb_win_expectancy
            we = mlb_win_expectancy(pbp, results)

        Pipeline next step (one line)::

            we.filter(pl.col("game_id") == "716390").sort("at_bat_index")
    """
    states = pbp_base_out_states(pbp)
    if states.height == 0:
        out = pl.DataFrame(schema=_WE_SCHEMA)
        return out.to_pandas() if return_as_pandas else out
    results = _one_result_per_game(results)
    assert states.schema["game_id"] == results.schema["game_id"], (
        f"game_id dtype mismatch: we={states.schema['game_id']} results={results.schema['game_id']}"
    )
    out = add_home_win_exp(states, scheduled=_scheduled(results), prior_weight=prior_weight).select(
        "game_id", "at_bat_index", "half", "home_win_exp"
    )
    last = out.group_by("game_id").agg(
        pl.col("at_bat_index").max().alias("at_bat_index"), pl.col("half").last().alias("half")
    )
    terminal = last.join(
        results.select("game_id", _terminal_win_exp()),
        on="game_id",
        how="inner",
    ).with_columns((pl.col("at_bat_index") + 1).alias("at_bat_index"))
    out = pl.concat([out, terminal.select("game_id", "at_bat_index", "half", "home_win_exp")], how="vertical")
    return out.to_pandas() if return_as_pandas else out


def mlb_win_probability_added(
    we: pl.DataFrame,
    *,
    perspective: str = "home",
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Per-play win-probability-added from a :func:`mlb_win_expectancy` frame.

    ``wpa_i = home_win_exp_{i+1} - home_win_exp_i`` within each game: the
    change the plate appearance on that row made. A game's rows add up to
    its result less its starting win expectancy (+-0.5 on
    :func:`mlb_win_expectancy` output). ``wpa`` is null on a game's last row,
    which has nothing after it, and where either win expectancy is null.

    Args:
        we: Output of :func:`mlb_win_expectancy` (needs ``game_id``,
            ``at_bat_index``, ``home_win_exp``).
        perspective: ``"home"`` (default) returns home-team WPA; any
            other value (e.g. ``"away"``) returns the sign-flipped
            (away-team) WPA.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per input row: on :func:`mlb_win_expectancy`
        output, one per plate appearance plus the game's terminal row, whose
        ``wpa`` is null.

        | Column | Type | Description |
        |---|---|---|
        | game_id | Utf8 | Game identifier |
        | at_bat_index | Int64 | Game-global sequential PA index |
        | wpa | Float64 | Win-probability added by this PA, from ``perspective`` |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_win_expectancy import mlb_win_probability_added
            wpa = mlb_win_probability_added(we)

        Pipeline next step (one line)::

            wpa.drop_nulls("wpa").sort(pl.col("wpa").abs(), descending=True).head()
    """
    if we.height == 0:
        out = pl.DataFrame(schema=_WPA_SCHEMA)
        return out.to_pandas() if return_as_pandas else out
    sign = 1.0 if perspective == "home" else -1.0
    out = we.sort(["game_id", "at_bat_index"]).with_columns(
        (sign * (pl.col("home_win_exp").shift(-1).over("game_id") - pl.col("home_win_exp"))).alias("wpa")
    )
    out = out.select("game_id", "at_bat_index", "wpa")
    return out.to_pandas() if return_as_pandas else out


def leverage_index(
    states: pl.DataFrame,
    we_table: pl.DataFrame,
    *,
    results: Optional[pl.DataFrame] = None,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Empirical (Tango) leverage index per base-out-score-inning state bucket.

    ``leverage_index(s) = E[|delta WE|] over the empirical next-state
    distribution from ``s``, divided by the league-average of that
    quantity (so the average state has ``leverage_index == 1``). A plate
    appearance's swing is ``|WE(next PA) - WE(this PA)|``: the change the
    PA starting in ``s`` causes, not the one that led into ``s``. After a
    game's last PA the next WE is the result (1 if the home team won, 0
    if it lost, 0.5 for a game called tied), read from that PA's
    ``score_diff`` and ``runs_on_play``.

    Args:
        states: Output of :func:`sportsdataverse.mlb.mlb_run_expectancy.pbp_base_out_states`.
        we_table: Output of :func:`build_we_table`. A single season's table is noisy to
            difference on low-swing states (the game's first PA moves WE by about 0.02); the
            published ``mlb_leverage_index`` tables pass one pooled across the 2015-2026
            regular seasons, while the swings are still averaged over the season's own PAs.
            A bucket missing from this table is scored with the logistic prior
            :func:`build_we_table` describes, not null. A seven-inning game reads the cell of a
            nine-inning game with as many innings left.
        results: The game-level results :func:`build_we_table` took, for their ``scheduled_innings``.
            Every game counts as nine innings without them.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per observed state bucket.

        | Column | Type | Description |
        |---|---|---|
        | inning_capped | Int64 | Inning; 10 is every inning past ``scheduled_innings`` |
        | half | Utf8 | ``"top"`` or ``"bottom"`` |
        | base_state | Utf8 | 3-char base occupancy |
        | outs_start | Int64 | Outs before the play (0-2) |
        | score_diff_bucket | Int64 | home - away score, clipped to [-6, 6] |
        | scheduled_innings | Int64 | Innings the game was scheduled for: 9, or 7 |
        | leverage_index | Float64 | Mean \\|delta WE\\| from this state, normalized to a 1.0 league average |

    Raises:
        ValueError: ``we_table`` lacks ``scheduled_innings`` (built before extra innings had their
            own cells), or holds seven-inning games and ``results`` is not given.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_win_expectancy import build_we_table, leverage_index
            table = build_we_table(states, results)
            li = leverage_index(states, table, results=results)
    """
    if states.height == 0 or we_table.height == 0:
        return pl.DataFrame(schema=_LI_SCHEMA)
    if (
        results is None
        and (we_table.get_column("scheduled_innings", default=pl.Series([_REGULATION])) != _REGULATION).any()
    ):
        raise ValueError("we_table holds games not scheduled for nine innings: pass results")
    bucketed = _bucket(states, None if results is None else _scheduled(results))
    looked = _lookup_we(bucketed, we_table).sort(["game_id", "at_bat_index"])
    # The swing of a PA is the WE change it CAUSES: from its own start-of-PA WE to the next PA's
    # (the next half's first PA across a half-inning boundary). After a game's last PA the game is
    # decided, so the next WE is the result: home - away after that PA = start-of-PA score_diff plus
    # the runs it scored for the batting side (bottom = home).
    last = pl.col("at_bat_index") == pl.col("at_bat_index").max().over("game_id")
    final_diff = pl.col("score_diff") + pl.when(pl.col("half") == "bottom").then(1).otherwise(-1) * pl.col(
        "runs_on_play"
    )
    result_we = pl.when(final_diff > 0).then(1.0).when(final_diff < 0).then(0.0).otherwise(0.5)
    next_we = pl.when(last).then(result_we).otherwise(pl.col("home_win_exp").shift(-1).over("game_id"))
    looked = looked.with_columns((next_we - pl.col("home_win_exp")).abs().alias("swing"))
    global_mean = looked["swing"].mean() or 1.0
    out = (
        looked.group_by(_WE_KEY)
        .agg((pl.col("swing").mean() / global_mean).alias("leverage_index"))
        .select(*_WE_KEY, "leverage_index")
    )
    return out.to_pandas() if return_as_pandas else out
