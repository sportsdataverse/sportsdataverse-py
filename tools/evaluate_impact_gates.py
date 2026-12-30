"""Evaluate possession gates on independently fitted odd/even regular-season games.

Run python -m tools.evaluate_impact_gates --data SDV_ROOT --releases DOWNLOADS --out OUTPUT.
DOWNLOADS contains {league}_possessions_{season}.parquet from {league}_stats_possessions.
The previous year's SPM is fit separately for each half. Reserve 2024 for priors so that
no training game enters the 2025-26 evaluation, even indirectly via adjusted RAPM.
"""

from __future__ import annotations

import argparse
import math
from pathlib import Path

import polars as pl

from sportsdataverse._common.rate_gates import ON_OFF_MIN_N
from sportsdataverse.nba.nba_adj_rapm import nba_adj_rapm
from sportsdataverse.nba.nba_bpm import nba_bpm
from tools import check_refit_reliability as refit
from tools.impact_minimums import candidate

START = {"nba": 2016, "wnba": 2006}
SIDES = {
    "rapm": ("o_rapm", "d_rapm"),
    "spm": ("ospm", "dspm"),
    "bpm": ("obpm", "dbpm"),
    "adj_rapm": ("o_adj_rapm", "d_adj_rapm"),
}
ON_COURT = {"off": "off_rtg_on", "def": "def_rtg_on", "total": "net_rtg_on"}


def season(
    data: refit.ProData, previous: list[pl.DataFrame], *, seed: int | None = None
) -> tuple[pl.DataFrame, list[pl.DataFrame]]:
    """Pair only players present in both halves, counting each side's own possessions."""
    league_id = refit.LEAGUE_ID[data.league]
    assignment = refit.alternate(data.games, seed)
    halves = []
    priors = []
    for h in (0, 1):
        games = [g for g, half in assignment.items() if half == h]
        part = data.poss.filter(pl.col("game_id").is_in(games))
        fit = refit.fit_rapm(part, league_id)
        rapm = fit.ratings()
        spm, _ = refit._spm(data, games, rapm)
        priors.append(spm)
        bpm = nba_bpm(
            data.players.filter(pl.col("game_id").is_in(games)),
            data.teams.filter(pl.col("game_id").is_in(games)),
            data.bio.select("player_id", "position_num"),
        )
        ratings = {"rapm": rapm, "spm": spm, "bpm": bpm}
        if previous:
            ratings["adj_rapm"] = nba_adj_rapm(part, refit._as_prior(previous[h]), league_id=league_id, n_samples=0)
        counts = refit.on_court(fit).select("player_id", "n_o", "n_d")
        rows = []
        for metric, frame in ratings.items():
            o, d = map(pl.col, SIDES[metric])
            joined = frame.join(counts, on="player_id", validate="1:1")
            no, nd = pl.col("n_o"), pl.col("n_d")
            for side, value, n in (("off", o, no), ("def", d, nd), ("total", o + d, no + nd)):
                rows.append(
                    joined.filter(value.is_finite()).select(
                        "player_id",
                        pl.lit(metric).alias("metric"),
                        pl.lit(side).alias("part"),
                        value.alias(f"refit_{h}"),
                        n.alias(f"n_{h}"),
                    )
                )
        halves.append(pl.concat(rows))
    return halves[0].join(halves[1], on=["player_id", "metric", "part"], validate="1:1").with_columns(
        league=pl.lit(data.league),
        season=pl.lit(data.season),
        provider=pl.lit("NBA Stats"),
        split=pl.lit("alternate" if seed is None else "seeded"),
    ), priors


def rebuild(data: Path, releases: Path) -> pl.DataFrame:
    rows = []
    for league, start in START.items():
        previous = []
        for year in range(start, 2027):
            path = releases / f"{league}_possessions_{year}.parquet"
            frame = refit.load_pro(data, league, year, path)
            if frame.poss["season"].unique().to_list() != [year] or not frame.games:
                raise ValueError(f"Invalid season in {path}")
            result, previous = season(frame, previous)
            print(league, year, len(frame.games), result.height, flush=True)
            if year != 2024:
                rows.append(result)
    return (
        refit.curves(pl.concat(rows))
        .with_columns(pl.col("span").replace({"through 2024": "through 2023"}))
        .sort("league", "metric", "part", "span")
    )


def evaluate(curves: pl.DataFrame) -> pl.DataFrame:
    """Freeze proposals using training evidence only. Holdout may reject but never retune them."""
    by = {}
    for row in curves.iter_rows(named=True):
        key = (row["league"], row["metric"], row["part"], row["span"])
        if key in by or row["provider"] != "NBA Stats" or row["era"] != refit.era(row["league"], 2025):
            raise ValueError(f"Unexpected or duplicate curve {key}")
        points = [(float(a), float(b)) for a, b, _ in (p.split(":") for p in row["curve"].split(";") if p)]
        seen = refit.first_half(points)
        m = row["half_signal_n"]
        by[key] = {
            "half_signal": str(m),
            "observed_n": str(seen) if seen else "",
            "largest_n": str(max((n for n, _ in points), default=0)),
        }
    rows = []
    for league in START:
        for metric, (o, d) in SIDES.items():
            for side, column in (("off", o), ("def", d), ("total", metric)):
                train = by.pop((league, metric, side, "through 2023"))
                test = by.pop((league, metric, side, "test"))
                n = candidate(train)
                m = float(test["half_signal"])
                r = None
                if n and test["observed_n"] and n <= float(test["largest_n"]) and math.isfinite(m) and m > 0:
                    r = n / (n + m)
                rows.append(
                    {
                        "league": league,
                        "metric": column,
                        "published": ON_OFF_MIN_N[league][ON_COURT[side]],
                        "candidate": n,
                        "holdout_r": r,
                        "decision": "unsupported" if r is None else "review" if r >= 0.5 else "below half signal",
                    }
                )
    if by:
        raise ValueError("Unrecognized curves")
    return pl.DataFrame(rows, infer_schema_length=None)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("data", "releases", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    curves = rebuild(args.data, args.releases)
    args.out.mkdir(parents=True, exist_ok=True)
    curves.write_csv(args.out / "impact_refits.csv")
    evaluate(curves).write_csv(args.out / "impact_gate_review.csv")


if __name__ == "__main__":
    main()
