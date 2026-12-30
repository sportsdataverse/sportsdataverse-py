# tools/fit_mlb_run_distribution_prior.py
"""Fit the MLB run-distribution prior and its weight (``sportsdataverse/mlb/_win_expectancy_model.py``).

Two constants come out of it:

* ``_MLB_RUN_COUNTS``: plate appearances of the 2015-2026 regular seasons by base-out state (24) and runs
  from the PA to the end of its half-inning (0 to 15 or more). The bottom of the 9th and of extra innings is
  left out, since a walk-off cuts it short. 7-inning doubleheaders (2020-2021) are counted as 9-inning
  games: the released schedule does not say how long a game was scheduled for.
* ``MLB_PRIOR_WEIGHT``: how many PAs that prior counts for in each state. For each season, half its games
  (by parity of ``game_pk``) estimate the distribution, with a prior from the other eleven seasons, and the
  other half scores it by log loss; both directions, all twelve seasons. The weight with the lowest mean
  log loss on ``WEIGHTS`` wins.

``counts`` reads the ``mlb_pbp``, ``mlb_runners`` and ``mlb_schedule`` releases (network, or ``--data-dir``
holding ``mlb_pbp_{year}.parquet`` and so on) and writes ``tests/fixtures/mlb_run_distribution/counts.parquet``.
``report`` needs only that file; ``tests/tools/test_fit_mlb_run_distribution_prior.py`` reruns it and holds
both constants to the result. Refit after a complete season by moving ``SEASONS`` forward.

Usage::

    uv run python tools/fit_mlb_run_distribution_prior.py counts [--data-dir DIR]
    uv run python tools/fit_mlb_run_distribution_prior.py report
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mlb._win_expectancy_model import BASE_STATES, MAX_RUNS, run_counts, run_distributions
from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

SEASONS = tuple(range(2015, 2027))
WEIGHTS = (1, 10, 25, 50, 100, 200, 400, 800, 1_600, 3_200, 10_000, 30_000, 100_000, 1_000_000)
COUNTS = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "mlb_run_distribution" / "counts.parquet"
_SHAPE = (len(BASE_STATES) * 3, MAX_RUNS + 1)


def _read(dataset: str, season: int, data_dir: Path | None) -> pl.DataFrame:
    if data_dir is not None:
        return pl.read_parquet(data_dir / f"{dataset}_{season}.parquet")
    from sportsdataverse.mlb.mlb_loaders import load_mlb_pbp, load_mlb_runners, load_mlb_schedule

    loader = {"mlb_pbp": load_mlb_pbp, "mlb_runners": load_mlb_runners, "mlb_schedule": load_mlb_schedule}[dataset]
    return loader([season])


def release_pbp(pbp: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """Released plate appearances under the statsapi names ``pbp_base_out_states`` reads.

    The automatic runner of an extra half-inning is only in the ``mlb_runners`` release (a movement that
    starts on 2nd), so it is put back as the ``runners`` text that function looks for.
    """
    on_second = (
        runners.filter(pl.col("origin_base") == "2B")
        .select("game_pk", "at_bat_index")
        .unique()
        .with_columns(pl.lit("{'originBase': '2B'}").alias("runners"))
    )
    return pbp.join(on_second, on=["game_pk", "at_bat_index"], how="left").select(
        pl.col("game_pk").cast(pl.Int64).cast(pl.Utf8).alias("game_id"),
        pl.col("inning").alias("about_inning"),
        pl.col("half_inning").alias("about_half_inning"),
        pl.col("at_bat_index").alias("about_at_bat_index"),
        pl.col("outs").alias("count_outs"),
        pl.col("home_score").alias("result_home_score"),
        pl.col("away_score").alias("result_away_score"),
        pl.col("post_on_first_id").alias("matchup_post_on_first_id"),
        pl.col("post_on_second_id").alias("matchup_post_on_second_id"),
        pl.col("post_on_third_id").alias("matchup_post_on_third_id"),
        pl.col("batter_id").alias("matchup_batter_id"),
        "runners",
    )


def build_counts(data_dir: Path | None = None) -> pl.DataFrame:
    rows = []
    for season in SEASONS:
        regular = _read("mlb_schedule", season, data_dir).filter(pl.col("game_type") == "R").select("game_pk").unique()
        pbp = _read("mlb_pbp", season, data_dir).join(regular, on="game_pk", how="semi")
        states = pbp_base_out_states(release_pbp(pbp, _read("mlb_runners", season, data_dir)))
        states = states.with_columns(pl.lit(9, dtype=pl.Int64).alias("scheduled_innings"))
        for fold in (0, 1):
            counts = run_counts(states.filter(pl.col("game_id").cast(pl.Int64) % 2 == fold))
            for (state, runs), n in np.ndenumerate(counts):
                rows.append((season, fold, BASE_STATES[state // 3], state % 3, runs, int(n)))
        print(season, states["game_id"].n_unique(), "games")
    return pl.DataFrame(rows, schema=["season", "fold", "base_state", "outs", "runs", "pa"], orient="row")


def _array(counts: pl.DataFrame) -> np.ndarray:
    """``counts`` rows of one season and fold as the 24 x 16 table (the file keeps that order)."""
    table: np.ndarray = counts["pa"].to_numpy().astype(float).reshape(_SHAPE)
    return table


def fit(counts: pl.DataFrame) -> tuple[np.ndarray, dict[int, float]]:
    """The pooled counts, and the mean held-out log loss per PA of every weight."""
    folds = {(s, f): _array(counts.filter(season=s, fold=f)) for s in SEASONS for f in (0, 1)}
    pooled: np.ndarray = np.sum(list(folds.values()), axis=0)
    loss = {}
    for weight in WEIGHTS:
        total = pa = 0.0
        for season in SEASONS:
            # a state-and-runs cell the other seasons never filled still needs a positive chance
            others = pooled - folds[season, 0] - folds[season, 1] + 1e-3
            for fold in (0, 1):
                held_out = folds[season, 1 - fold]
                total -= float((held_out * np.log(run_distributions(folds[season, fold], others, weight))).sum())
                pa += float(held_out.sum())
        loss[weight] = total / pa
    return pooled, loss


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("counts", "report"))
    parser.add_argument("--data-dir", type=Path, help="read the release files from here instead of the network")
    args = parser.parse_args()
    if args.command == "counts":
        COUNTS.parent.mkdir(parents=True, exist_ok=True)
        build_counts(args.data_dir).write_parquet(COUNTS, compression="zstd")
    pooled, loss = fit(pl.read_parquet(COUNTS))
    for weight, value in loss.items():
        print(f"weight {weight:>9,}: held-out log loss {value:.6f}")
    print("MLB_PRIOR_WEIGHT =", float(min(loss, key=lambda w: loss[w])))
    print("_MLB_RUN_COUNTS = (")
    for state, row in enumerate(pooled.astype(int).tolist()):
        print(f"    ({', '.join(map(str, row))}),  # {BASE_STATES[state // 3]} {state % 3} out")
    print(")")


if __name__ == "__main__":
    main()
