"""Fit the constants of ``mlb_pitch_era``: ``siera_coef`` and the league baselines ``x_era`` converts with.

Both were seeds from published references until 2026-12-27, when the fitted ``siera_coef`` replaced ``SEEDS``. The
league baselines are still seeds: this script prints the fitted ones beside them and changes nothing.

* **siera_coef**: ordinary least squares of a pitcher's ERA in the NEXT season on this season's strikeout, walk and
  ground-ball rates in the ``siera_like`` form. Rates come from ``mlb_pitch_era._pitcher_rates``, the code that
  scores them. Pitchers with ``MIN_BF`` batters faced in both seasons. Fitted on season pairs that end by
  ``FIT_THROUGH``; the later pairs are only scored, against the shipped coefficients, the seeds, last season's ERA and the
  fitted seasons' average ERA.
* **league baselines**, one set per season: ``league_era`` (27 * earned runs / outs), ``pa_per_9``
  (27 * batters faced / outs), ``league_woba`` (Savant's wOBA value over its denominator, errors and fielder's
  choices counted as outs) and ``woba_scale``: one over the
  slope of a plate appearance's run value (``delta_run_exp`` summed over its pitches) on its wOBA value. The league
  average of the expected wOBA ``x_era`` reads is printed too, since ``x_era`` is off at the average pitcher by
  whatever ``league_woba`` misses it by.

``collect`` reads the Statcast releases, Retrosheet's pitching lines and the Chadwick register (network, under a
minute) and writes two small tables under ``tests/fixtures/mlb_pitching/era_siera``; ``report`` needs only those.
Refit after a complete season by moving ``SEASONS`` forward.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties may
contact Retrosheet at "www.retrosheet.org".

Usage::

    uv run python -m tools.models.mlb_pitching.fit_era_siera collect
    uv run python -m tools.models.mlb_pitching.fit_era_siera report
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from pathlib import Path
from typing import overload

import numpy as np
import polars as pl

from sportsdataverse._common.metrics import spearman_corr
from sportsdataverse.mlb.mlb_pitch_era import _pitcher_rates
from sportsdataverse.mlb.mlb_pitching_constants import LEAGUE_BASELINES, rmse

SEASONS = tuple(range(2015, 2027))
FIT_THROUGH = 2023
MIN_BF = 200
TABLES = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "mlb_pitching" / "era_siera"
TERMS = ("intercept", "k_pct", "bb_pct", "gb_pct", "gb_pct^2", "k_pct*gb_pct")
#: Savant's ``woba_value`` gives these the value of a single; wOBA counts both as outs.
NOT_ON_BASE = ("field_error", "fielders_choice")
#: ``siera_coef`` as it shipped until 2026-12-27.
SEEDS = (6.0, -12.0, 8.0, -3.0, 2.0, 1.0)
_BOOTSTRAPS = 2_000


def pitcher_season(statcast: pl.DataFrame, season: int) -> pl.DataFrame:
    """One season's regular-season rates per pitcher, from the counts ``siera_like`` uses."""
    rates = _pitcher_rates(statcast.filter(pl.col("game_type") == "R"), season)
    return rates.select("pitcher", "season", "batters_faced", "strikeouts", "walks", "batted_balls", "ground_balls")


def league_season(statcast: pl.DataFrame, season: int) -> pl.DataFrame:
    """One season's league sums for ``league_woba`` and ``woba_scale``, over regular-season plate appearances."""
    regular = statcast.filter(pl.col("game_type") == "R")
    ends = pl.col("events").is_not_null() & (pl.col("events") != "")
    value = pl.when(pl.col("events").is_in(NOT_ON_BASE)).then(0.0).otherwise(pl.col("woba_value"))
    pa = (
        regular.group_by("game_pk", "at_bat_number")
        .agg(
            run_value=pl.col("delta_run_exp").sum(),
            woba_value=value.filter(ends).last(),
            woba_denom=pl.col("woba_denom").filter(ends).last(),
        )
        .filter(pl.col("woba_denom") == 1, pl.col("woba_value").is_not_null())
    )
    x, y = pl.col("woba_value"), pl.col("run_value")
    expected = pl.col("estimated_woba_using_speedangle")
    return pa.select(
        season=pl.lit(season, dtype=pl.Int64),
        woba_pa=pl.len().cast(pl.Int64),
        league_woba=x.mean(),
        runs_per_woba=pl.cov(x, y) / x.var(),
    ).with_columns(regular.select(league_x_woba=expected.mean()))


def earned_runs(lines: pl.DataFrame, register: pl.DataFrame, season: int) -> pl.DataFrame:
    """Outs and earned runs per MLB pitcher id from Retrosheet's regular-season pitching lines.

    Raises:
        ValueError: a pitcher has no MLB id in the register, so the league totals would be short.
    """
    totals = (
        lines.filter(pl.col("gametype") == "regular", pl.col("stattype") == "value")
        .group_by("id")
        .agg(outs=pl.col("p_ipouts").sum(), earned_runs=pl.col("p_er").sum(), retro_bf=pl.col("p_bfp").sum())
    )
    ids = register.filter(pl.col("key_retro").is_not_null(), pl.col("key_mlbam").is_not_null()).select(
        id="key_retro", pitcher="key_mlbam"
    )
    out = totals.join(ids, on="id", how="left", validate="1:1")
    unmatched = out.filter(pl.col("pitcher").is_null())["id"].to_list()
    if unmatched:
        raise ValueError(f"{season}: no MLB id for {unmatched}")
    return out.select("pitcher", "outs", "earned_runs", "retro_bf")


def collect(seasons: tuple[int, ...] = SEASONS) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The pitcher-season and league-season tables ``report`` reads."""
    from sportsdataverse.mlb.mlb_loaders import load_mlb_statcast
    from sportsdataverse.mlb.mlb_people_register import load_mlb_chadwick_register
    from sportsdataverse.mlb.mlb_retrosheet import load_mlb_retrosheet_pitching

    register = load_mlb_chadwick_register()
    pitchers, league = [], []
    for season in seasons:
        statcast = load_mlb_statcast([season])
        runs = earned_runs(load_mlb_retrosheet_pitching([season]), register, season)
        pitchers.append(pitcher_season(statcast, season).join(runs, on="pitcher", how="full", coalesce=True))
        league.append(league_season(statcast, season))
        print(f"{season}: {pitchers[-1].height} pitchers", flush=True)
    return pl.concat(pitchers).sort("season", "pitcher"), pl.concat(league).sort("season")


def with_rates(pitchers: pl.DataFrame) -> pl.DataFrame:
    """Add ``k_pct``, ``bb_pct``, ``gb_pct`` and ``era``."""
    return pitchers.with_columns(
        k_pct=pl.col("strikeouts") / pl.col("batters_faced"),
        bb_pct=pl.col("walks") / pl.col("batters_faced"),
        gb_pct=pl.col("ground_balls") / pl.col("batted_balls"),
        era=27.0 * pl.col("earned_runs") / pl.col("outs"),
    )


def season_pairs(pitchers: pl.DataFrame, min_bf: int = MIN_BF) -> pl.DataFrame:
    """Each pitcher's rates in one season beside their ERA in the next, ``min_bf`` batters faced in both."""
    regulars = with_rates(pitchers.filter(pl.col("batters_faced") >= min_bf, pl.col("outs") > 0))
    following = regulars.select("pitcher", (pl.col("season") - 1).alias("season"), next_era="era")
    return regulars.join(following, on=["pitcher", "season"], how="inner").sort("season", "pitcher")


_Vector = np.ndarray[tuple[int], np.dtype[np.float64]]
_Matrix = np.ndarray[tuple[int, int], np.dtype[np.float64]]


def design(pairs: pl.DataFrame) -> _Matrix:
    """The ``siera_like`` terms, in the order of ``siera_coef``."""
    k, bb, gb = (pairs[c].to_numpy() for c in ("k_pct", "bb_pct", "gb_pct"))
    terms: _Matrix = np.column_stack([np.ones(len(k)), k, bb, gb, gb**2, k * gb])
    return terms


def fit_siera(pairs: pl.DataFrame) -> _Vector:
    """Least-squares ``siera_coef`` of next season's ERA."""
    coef: _Vector
    coef, *_ = np.linalg.lstsq(design(pairs), pairs["next_era"].to_numpy(), rcond=None)
    return coef


def split(pairs: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The pairs to fit on (next season up to ``FIT_THROUGH``) and the later ones, which are only scored."""
    fitted = pl.col("season") + 1 <= FIT_THROUGH
    return pairs.filter(fitted), pairs.filter(~fitted)


@overload
def resampled(pairs: pl.DataFrame, statistic: Callable[[np.ndarray], _Vector], n: int = _BOOTSTRAPS) -> _Matrix: ...


@overload
def resampled(pairs: pl.DataFrame, statistic: Callable[[np.ndarray], float], n: int = _BOOTSTRAPS) -> _Vector: ...


def resampled(
    pairs: pl.DataFrame, statistic: Callable[[np.ndarray], float | _Vector], n: int = _BOOTSTRAPS
) -> _Vector | _Matrix:
    """``statistic(rows)`` over ``n`` resamples of whole pitchers (their seasons stay together)."""
    rng = np.random.default_rng(0)
    groups = [
        np.asarray(g) for g in pairs.with_row_index("row").group_by("pitcher", maintain_order=True).agg("row")["row"]
    ]
    # One row per replicate, with one RMSE gap or a vector of coefficients.
    draws: _Vector | _Matrix = np.array(
        [statistic(np.concatenate([groups[i] for i in rng.integers(0, len(groups), len(groups))])) for _ in range(n)]
    )
    return draws


def baselines(pitchers: pl.DataFrame, league: pl.DataFrame) -> pl.DataFrame:
    """The fitted league baselines, one row per season."""
    totals = pitchers.group_by("season").agg(pl.col("outs", "earned_runs", "retro_bf").sum())
    return (
        league.join(totals, on="season", how="inner")
        .select(
            "season",
            league_era=27.0 * pl.col("earned_runs") / pl.col("outs"),
            league_woba="league_woba",
            woba_scale=1.0 / pl.col("runs_per_woba"),
            pa_per_9=27.0 * pl.col("retro_bf") / pl.col("outs"),
            league_x_woba="league_x_woba",
        )
        .sort("season")
    )


def report(pitchers: pl.DataFrame, league: pl.DataFrame) -> None:
    """Print both fits beside the shipped values."""
    fitted = baselines(pitchers, league)
    print("league baselines, fitted (shipped)")
    for row in fitted.iter_rows(named=True):
        shipped = LEAGUE_BASELINES.get(row["season"])
        cells = []
        for name, digits in (("league_era", 2), ("league_woba", 3), ("woba_scale", 2), ("pa_per_9", 1)):
            old = f" ({getattr(shipped, name):.{digits}f})" if shipped else ""
            cells.append(f"{name} {row[name]:.{digits}f}{old}")
        at_average = ""
        if shipped:
            miss = (
                shipped.league_era
                + (row["league_x_woba"] - shipped.league_woba) / shipped.woba_scale * shipped.pa_per_9
                - row["league_era"]
            )
            at_average = f"; x_era at the league average {miss:+.2f}"
        print(f"  {row['season']}: {', '.join(cells)}, expected wOBA {row['league_x_woba']:.3f}{at_average}")

    pairs = season_pairs(pitchers)
    fit_rows, held_out = split(pairs)
    coef = fit_siera(fit_rows)
    x_fit, y_fit = design(fit_rows), fit_rows["next_era"].to_numpy()
    se = resampled(fit_rows, lambda r: np.linalg.lstsq(x_fit[r], y_fit[r], rcond=None)[0]).std(axis=0, ddof=1)
    shipped_coef = np.asarray(LEAGUE_BASELINES[max(LEAGUE_BASELINES)].siera_coef)
    print(f"siera_coef, {fit_rows.height} pairs into {fit_rows['season'].min() + 1}-{FIT_THROUGH}")
    for term, new, err, now, seed in zip(TERMS, coef, se, shipped_coef, SEEDS):
        print(f"  {term:13s} {new:8.4f} (SE {err:.2f}), shipped {now:g}, seed {seed:g}")

    actual = held_out["next_era"].to_numpy()
    predictions = {
        "refit": design(held_out) @ coef,
        "shipped": design(held_out) @ shipped_coef,
        "seeds": design(held_out) @ np.array(SEEDS),
        "last ERA": held_out["era"].to_numpy(),
        "average": np.full(held_out.height, y_fit.mean()),
    }
    print(f"next-season ERA, {held_out.height} pairs into {FIT_THROUGH + 1}-{held_out['season'].max() + 1}")
    for name, predicted in predictions.items():
        rank = "" if name == "average" else f", rank correlation {spearman_corr(predicted, actual):.3f}"
        print(f"  {name:9s} RMSE {rmse(predicted, actual):.3f}, mean error {np.mean(predicted - actual):+.2f}{rank}")
    for rival in ("seeds", "last ERA", "average"):
        gap = resampled(
            held_out,
            lambda r: rmse(predictions["refit"][r], actual[r]) - rmse(predictions[rival][r], actual[r]),
        )
        interval: _Vector = np.quantile(gap, [0.025, 0.975])
        low, high = interval
        point = rmse(predictions["refit"], actual) - rmse(predictions[rival], actual)
        print(f"  refit minus {rival}: {point:+.3f} RMSE (95% {low:+.3f} to {high:+.3f})")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("command", choices=["collect", "report"])
    ap.add_argument("--tables", type=Path, default=TABLES, help="where the two tables are")
    args = ap.parse_args(argv)
    files = [args.tables / f"{name}.parquet" for name in ("pitcher_seasons", "league_seasons")]
    if args.command == "collect":
        args.tables.mkdir(parents=True, exist_ok=True)
        for table, path in zip(collect(), files):
            table.write_parquet(path, compression="zstd")
        return 0
    report(*(pl.read_parquet(f) for f in files))
    return 0


if __name__ == "__main__":
    sys.exit(main())
