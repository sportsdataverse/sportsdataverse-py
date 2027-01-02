"""Fit ``PRESEASON_RANGE``: what a college preseason prior says about the season's final rating.

One row per Division I team and season: the prior as of the summer before, the final AdjEM (this
season's games alone, no prior), and the regular-season wins. The line, the 80% half width and the
spread of the miss are fit on the seasons to 2021; 2022 on is only scored, once the fit stands::

    uv run python tools/models/mbb_prediction/fit_preseason_range.py --league mens --first 2010
    uv run python tools/models/mbb_prediction/fit_preseason_range.py --league womens --first 2012

Each run rewrites its league's entry in ``preseason_range.json`` beside this script. The women start in
2012: ESPN's women's boxes before that rate too few games (the prior and the final rating correlate at
0.50 in 2010 and 0.71 in 2011, against 0.84 or more in every season since).

Not used: the prior as it is, with the season sim's own spread (``PRESEASON_PRIOR.rating_sd`` over its
weight). On the fit seasons its 80% range held 87% (men) and 90% (women) of the win totals, and the best
fifth of women's teams won 0.8 games more than it said.
"""

from __future__ import annotations

import argparse
import datetime
import json
import warnings
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.mbb.mbb_college_season import SeasonInputs, normalize_college_schedule, season_inputs
from sportsdataverse.mbb.mbb_preseason import PreseasonRange, preseason_outlook
from sportsdataverse.mbb.mbb_team_ratings import _league_loaders

OUT = Path(__file__).with_name("preseason_range.json")
LAST_FIT, LAST = 2021, 2026


def _wins(games: pl.DataFrame) -> pl.DataFrame:
    """Regular-season wins per team over the games with a score."""
    home = pl.col("home_score") > pl.col("away_score")
    sides = [games.select(team_id="home_team_id", won=home), games.select(team_id="away_team_id", won=~home)]
    return pl.concat(sides).group_by("team_id").agg(pl.col("won").sum().cast(pl.Int64).alias("wins"))


def _load(league: str, first: int) -> dict[int, tuple[SeasonInputs, pl.DataFrame]]:
    """Each season's inputs as of the summer before, and its teams' prior, final rating and wins."""
    load_schedule, load_box = _league_loaders(league)
    out, before = {}, None
    for season in range(first - 1, LAST + 1):
        now = (normalize_college_schedule(load_schedule([season])), load_box([season]))
        if before is not None:
            summer = datetime.date(season - 1, 8, 1)
            pre = season_inputs(
                *now, as_of_date=summer, league=league, ineligible=(), prior_season=before, net_method="blend"
            )
            final = season_inputs(*now, league=league, ineligible=(), net_method="blend").resume.select(
                "team_id", final="adj_em"
            )
            scored = pre.remaining.filter(pl.col("completed").fill_null(False) & pl.col("home_score").is_not_null())
            truth = pre.resume.select("season", "team_id", prior="adj_em").join(final, on="team_id", how="left")
            out[season] = (pre, truth.join(_wins(scored), on="team_id", how="left").drop_nulls())
        before = now
    return out


def _fit(rows: pl.DataFrame) -> PreseasonRange:
    slope = rows.select(pl.cov("prior", "final") / pl.col("prior").var()).item()
    intercept = rows["final"].mean() - slope * rows["prior"].mean()  # type: ignore[operator]
    miss = rows["final"] - intercept - slope * rows["prior"]
    return PreseasonRange(
        round(intercept, 3), round(slope, 3), round(miss.abs().quantile(0.8), 2), round(miss.std(), 2)
    )  # type: ignore[arg-type]


def _score(seasons: dict[int, tuple[SeasonInputs, pl.DataFrame]], fit: PreseasonRange, league: str) -> dict[str, Any]:
    """How often the ranges held, and how far off the ratings and wins were."""
    j = pl.concat(
        [
            preseason_outlook(pre, league=league, n_sims=4000, fitted=fit).join(truth, on="team_id", validate="1:1")
            for pre, truth in seasons.values()
        ]
    )
    return {
        "seasons": sorted(seasons),
        "teams": j.height,
        **j.select(
            rating_r=pl.corr("rating", "final"),
            rating_mae=(pl.col("final") - pl.col("rating")).abs().mean(),
            rating_in_range=pl.col("final").is_between("rating_lo", "rating_hi").mean(),
            wins_mae=(pl.col("wins") - pl.col("proj_wins")).abs().mean(),
            # wins are whole: the ends count half, or the range would hold more than it claims
            wins_in_range=pl.col("wins").is_between("wins_lo", "wins_hi", closed="none").mean()
            + 0.5 * (pl.col("wins").is_in(pl.concat_list("wins_lo", "wins_hi"))).mean(),
        )
        .with_columns(pl.all().round(4))
        .row(0, named=True),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--league", choices=["mens", "womens"], required=True)
    parser.add_argument("--first", type=int, required=True)
    args = parser.parse_args()
    warnings.filterwarnings("ignore")
    seasons = _load(args.league, args.first)
    train = {s: v for s, v in seasons.items() if s <= LAST_FIT}
    fit = _fit(pl.concat([t for _, t in train.values()]))
    held = {s: v for s, v in seasons.items() if s > LAST_FIT}
    report = {
        "fitted": fit._asdict(),
        "fit": _score(train, fit, args.league),
        "held_out": _score(held, fit, args.league),
    }
    saved = json.loads(OUT.read_text()) if OUT.exists() else {}
    OUT.write_text(json.dumps({**saved, args.league: report}, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
