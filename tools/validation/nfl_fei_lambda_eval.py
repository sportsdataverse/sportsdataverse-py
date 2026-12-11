"""Evaluate ``RatingsConfig.fei_ridge_lambda``, the penalty of the NFL drive-level ratings.

Criterion (modeled on the one recorded for the play-level ``ridge_lambda``, whose script is lost): for each
regular-season week 6-18, fit :func:`sportsdataverse.nfl.nfl_ratings.fei_ratings` as of
that week's first kickoff (games strictly before it), score each of the week's games by
``fei_net[home] - fei_net[away]``, and take the Spearman correlation with the realized
home margin across the week's games. The score of a lambda is the mean over every week
of every season. Reads the published nflverse pbp and schedules (network); writes nothing.

Usage::

    uv run python tools/validation/nfl_fei_lambda_eval.py 2017 2018 2019 2020 2021 2022

Run 2026-12-10 on 2017-2022 (2023 is the oracle-gate season and stays out):

    lambda   mean spearman (74 weeks)   paired diff vs 25, +/- 2 SE
       5     0.3615                     -0.0077 +/- 0.0086
      10     0.3632                     -0.0060 +/- 0.0074
      25     0.3691                      0
      50     0.3697                     +0.0006 +/- 0.0077
     100     0.3748                     +0.0057 +/- 0.0117
     200     0.3785                     +0.0094 +/- 0.0138
     400     0.3725                     +0.0034 +/- 0.0149
     800     0.3718                     +0.0026 +/- 0.0156

No value differs from 25 by more than 2 SE (the argmax, 200, is +0.0094), so 25 is
kept: it keeps ~88% of a full season's drive signal, so late-season levels read as EPA
per drive, where 200 would keep about half. The criterion ranks a
difference of ratings, which uniform shrinkage barely moves, so it cannot test the level.
Weeks are treated as independent units; their within-season autocorrelation is small.
"""

from __future__ import annotations

import argparse
import datetime as dt

import numpy as np
import polars as pl

from sportsdataverse._temporal import as_date
from sportsdataverse.nfl.nfl_loaders import load_nfl_pbp, load_nfl_schedule
from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, as_of_ratings_split, spearman_corr
from sportsdataverse.nfl.nfl_ratings import fei_ratings

GRID = (5.0, 10.0, 25.0, 50.0, 100.0, 200.0, 400.0, 800.0)
SHIPPED = 25.0


def week_scores(season: int, lams: tuple[float, ...]) -> dict[float, list[float]]:
    """Per-week Spearman of the as-of ``fei_net`` difference with the home margin, per lambda."""
    # nflverse pbp carries today's abbreviations; the schedule keeps the old ones.
    relocated = {"OAK": "LV", "SD": "LAC", "STL": "LA"}
    sched = load_nfl_schedule([season]).with_columns(
        pl.col("game_id").cast(pl.Utf8),
        as_date(pl.col("gameday")).alias("gameday"),
        pl.col("home_team").replace(relocated),
        pl.col("away_team").replace(relocated),
    )
    plays = load_nfl_pbp([season]).with_columns(pl.col("game_id").cast(pl.Utf8))
    assert plays.schema["game_id"] == sched.schema["game_id"]
    plays = plays.join(sched.select("game_id", "gameday"), on="game_id", how="left")
    reg = sched.filter((pl.col("game_type") == "REG") & pl.col("result").is_not_null())
    out: dict[float, list[float]] = {lam: [] for lam in lams}
    for week in range(6, 19):
        games = reg.filter(pl.col("week") == week)
        if games.height < 4:
            continue
        cutoff: dt.date = games["gameday"].min()
        prior = as_of_ratings_split(plays, cutoff)
        for lam in lams:
            fei = fei_ratings(prior, config=RatingsConfig(fei_ridge_lambda=lam)).select("team_id", "fei_net")
            assert fei.schema["team_id"] == games.schema["home_team"] == pl.Utf8
            j = games.join(fei.rename({"team_id": "home_team", "fei_net": "h"}), on="home_team").join(
                fei.rename({"team_id": "away_team", "fei_net": "a"}), on="away_team"
            )
            assert j.height == games.height, (season, week, j.height, games.height)
            out[lam].append(spearman_corr((j["h"] - j["a"]).to_numpy(), j["result"].to_numpy()))
    return out


def main(argv: list[str] | None = None) -> None:
    """Print the mean weekly Spearman per lambda over the given seasons."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("seasons", nargs="+", type=int)
    args = ap.parse_args(argv)
    scores: dict[float, list[float]] = {lam: [] for lam in GRID}
    for season in args.seasons:
        for lam, vals in week_scores(season, GRID).items():
            scores[lam].extend(vals)
            print(f"  {season} lambda {lam:>5}: {sum(vals) / len(vals):.4f} over {len(vals)} weeks")
    print(f"lambda   mean spearman   paired diff vs {SHIPPED:g} (+/- 2 SE, weeks as units)")
    base = np.array(scores[SHIPPED])
    for lam in GRID:
        vals = np.array(scores[lam])
        d = vals - base
        se = d.std(ddof=1) / np.sqrt(len(d))
        print(f"{lam:>6}   {vals.mean():.4f} ({len(vals)} weeks)   {d.mean():+.4f} +/- {2 * se:.4f}")


if __name__ == "__main__":
    main()
