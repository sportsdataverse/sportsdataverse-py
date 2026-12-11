"""Choose the NFL home-field prior (``RatingsConfig.hfa_prior_games`` / ``hfa_prior_seasons``) walk-forward.

Early vintages of ``nfl_ratings`` fit the home term from a week or two of games: as of week 2 of
2023 the drive fit put it at -0.26 EPA per drive. ``season_hfa_prior`` pulls it toward the
games-weighted mean of the last ``hfa_prior_seasons`` full-season fits, with the weight of
``hfa_prior_games`` games. This script picks both, walk-forward:

* seasons run in order; season ``s`` only ever sees the table rows of seasons before it, and
  its own full-season fit joins the table after it is scored (no holdout leakage);
* a vintage ``as_of_week = W`` fits on games strictly before week W's first kickoff (exclusive,
  as the nfl-data ``ratings_weekly`` builder does), via the same private fits ``nfl_ratings`` runs;
* score: RMSE across teams of the vintage's ``adj_net`` / ``fei_net`` against the same season's
  full-season free fit (the best estimate of the level the vintage is after), plus the Spearman of
  the vintage's net difference with week W's realized home margins (out of sample);
* the pair (or the free fit, ``g = 0``) minimizes the play + drive RMSE over every vintage of the tuning seasons (weeks 2-18 and
  the full season, so an early gain is weighed against what the shrink costs later), and is
  reported on the disjoint holdout seasons, early (W = 2, 3, 4), late and full season, against the
  free fit.

Reads the published nflverse pbp and schedules (network, or ``--cache`` parquet copies); writes
the per-vintage rows to ``--out`` and prints the table rows for ``NFL_SEASON_HFA``.

Usage::

    uv run python tools/validation/nfl_hfa_prior_eval.py --out hfa_eval.parquet --cache pbp_cache
"""

from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse._temporal import as_date
from sportsdataverse.nfl import nfl_prediction_constants as npc
from sportsdataverse.nfl.nfl_loaders import load_nfl_pbp, load_nfl_schedule
from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, as_of_ratings_split, spearman_corr
from sportsdataverse.nfl.nfl_ratings import _RIDGE_INPUT_COLUMNS, _efficiency_fit, _fei_fit

SEASONS = range(1999, 2026)
TUNE = range(2002, 2018)
HOLDOUT = range(2018, 2026)
EARLY = (2, 3, 4)
WEEKS = (2, 3, 4, 6, 10, 14, 18)
FULL = 99  # the full-season fit (REG + POST): its RMSE is the shift from the free fit itself
GAMES = (0.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1e6)  # 1e6: pinned at the prior
PRIOR_SEASONS = (1, 3, 5, 10)
FITS = {"play": ("adj_net", _efficiency_fit), "drive": ("fei_net", _fei_fit)}


def load(season: int, cache: Path | None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Ridge columns + ``gameday`` for the season's plays, and its completed REG games."""
    relocated = {"OAK": "LV", "SD": "LAC", "STL": "LA"}  # pbp carries today's abbreviations
    sched = load_nfl_schedule([season]).with_columns(
        pl.col("game_id").cast(pl.Utf8),
        as_date(pl.col("gameday")).alias("gameday"),
        pl.col("home_team").replace(relocated),
        pl.col("away_team").replace(relocated),
    )
    path = cache / f"pbp_{season}.parquet" if cache else None
    if path and path.exists():
        plays = pl.read_parquet(path)
    else:
        plays = load_nfl_pbp([season]).select(_RIDGE_INPUT_COLUMNS).with_columns(pl.col("game_id").cast(pl.Utf8))
        if path:
            plays.write_parquet(path)
    assert plays.schema["game_id"] == sched.schema["game_id"]
    plays = plays.join(sched.select("game_id", "gameday"), on="game_id", how="left")
    reg = sched.filter((pl.col("game_type") == "REG") & pl.col("result").is_not_null())
    return plays, reg


def score(rating: pl.DataFrame, final: pl.DataFrame, games: pl.DataFrame, col: str) -> tuple[float, float]:
    """(RMSE of ``col`` against the full-season fit, Spearman of the net difference with the margin)."""
    assert rating.schema["team_id"] == final.schema["team_id"] == games.schema["home_team"]
    j = rating.select("team_id", col).join(final.select("team_id", pl.col(col).alias("f")), on="team_id")
    rmse = float(np.sqrt(((j[col] - j["f"]) ** 2).mean()))
    g = games.join(rating.select(pl.col("team_id").alias("home_team"), pl.col(col).alias("h")), on="home_team").join(
        rating.select(pl.col("team_id").alias("away_team"), pl.col(col).alias("a")), on="away_team"
    )
    rho = spearman_corr((g["h"] - g["a"]).to_numpy(), g["result"].to_numpy()) if g.height >= 4 else float("nan")
    return rmse, rho


def season_rows(season: int, plays: pl.DataFrame, reg: pl.DataFrame) -> list[dict]:
    """Every (week, fit, prior seasons, prior games) vintage of one season, scored."""
    free = RatingsConfig(hfa_prior_games=0.0)
    finals = {fit: fn(plays, free, None)[0] for fit, (_, fn) in FITS.items()}
    rows = []
    for week in (*WEEKS, FULL):
        games = reg.filter(pl.col("week") == week)
        if week != FULL and games.height < 4:
            continue
        cutoff: dt.date = games["gameday"].min() if week != FULL else dt.date(season + 1, 6, 1)
        prior_plays = as_of_ratings_split(plays, cutoff)
        n_games = prior_plays["game_id"].n_unique()
        for k in PRIOR_SEASONS:
            for g in GAMES:
                if g == 0.0 and k != PRIOR_SEASONS[0]:
                    continue  # the free fit does not depend on k
                cfg = RatingsConfig(hfa_prior_games=g, hfa_prior_seasons=k)
                prior = npc.season_hfa_prior(season, cfg) or (None, None)
                for i, (fit, (col, fn)) in enumerate(FITS.items()):
                    rating, home = fn(prior_plays, cfg, prior[i])
                    rmse, rho = score(rating, finals[fit], games, col)
                    rows.append(
                        {"season": season, "week": week, "games_fit": n_games, "fit": fit, "k": k, "g": g}
                        | {"prior": prior[i], "home": home, "rmse": rmse, "rho": rho}
                    )
    return rows


def paired(df: pl.DataFrame, fit: str, k: int, g: float, seasons: range, weeks: tuple[int, ...], metric: str) -> str:
    """Mean ``metric`` of (k, g) minus the free fit, with a season-clustered t.

    A season's vintages share its prior, its target and (week W holds weeks before W) its games, so
    the season is the unit: the per-season mean differences give the SE.
    """
    sel = df.filter(pl.col("fit") == fit, pl.col("season").is_in(list(seasons)), pl.col("week").is_in(list(weeks)))
    base = sel.filter(pl.col("g") == 0.0).select("season", "week", pl.col(metric).alias("b"))
    d = sel.filter(pl.col("k") == k, pl.col("g") == g).join(base, on=["season", "week"]).drop_nans(metric)
    per = d.group_by("season").agg((pl.col(metric) - pl.col("b")).mean().alias("diff"))["diff"].to_numpy()
    se = per.std(ddof=1) / np.sqrt(len(per))
    t = per.mean() / se if se > 0 else float("nan")
    return f"free {d['b'].mean():.4f} -> {d[metric].mean():.4f} ({per.mean():+.4f}, t={t:.1f}, {len(per)} seasons)"


def main(argv: list[str] | None = None) -> None:
    """Run the walk-forward, print the table rows and the before/after summary."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cache", type=Path, default=None)
    args = ap.parse_args(argv)
    if args.cache:
        args.cache.mkdir(parents=True, exist_ok=True)
    npc.NFL_SEASON_HFA.clear()  # rebuilt season by season below; never read ahead
    rows: list[dict] = []
    free = RatingsConfig(hfa_prior_games=0.0)
    for season in SEASONS:
        plays, reg = load(season, args.cache)
        if npc.NFL_SEASON_HFA:  # 1999 has no earlier season to shrink toward
            rows += season_rows(season, plays, reg)
        _, h_play = _efficiency_fit(plays, free, None)
        _, h_drive = _fei_fit(plays, free, None)
        npc.NFL_SEASON_HFA[season] = (plays["game_id"].n_unique(), round(h_play, 5), round(h_drive, 5))
        print(f"    {season}: {npc.NFL_SEASON_HFA[season]},", flush=True)
    df = pl.DataFrame(rows)
    df.write_parquet(args.out)
    # Selection: every vintage the tuning seasons publish (weeks 2-18 and the full season) counts,
    # so an early-week gain is weighed against what the shrink costs a late or full-season fit.
    tune = (
        df.filter(pl.col("season").is_in(list(TUNE)))  # the free fit (g = 0) competes too
        .group_by("fit", "k", "g")
        .agg(pl.col("rmse").mean())
        .group_by("k", "g")
        .agg(pl.col("rmse").sum())
        .sort("rmse")
    )
    print(f"\ntuning {TUNE.start}-{TUNE.stop - 1}, all vintages, play + drive mean RMSE:\n{tune.head(8)}")
    k, g = tune["k"][0], tune["g"][0]
    for fit in FITS:
        for label, seasons, weeks in (
            ("holdout early", HOLDOUT, EARLY),
            ("holdout late (10-18)", HOLDOUT, (10, 14, 18)),
            ("holdout full season", HOLDOUT, (FULL,)),
            ("tuning early", TUNE, EARLY),
        ):
            for metric in ("rmse",) if weeks == (FULL,) else ("rmse", "rho"):
                print(f"  {fit} k={k} g={g:g} {label} {metric}: {paired(df, fit, k, g, seasons, weeks, metric)}")
    w2 = df.filter(
        pl.col("season") == 2023, pl.col("week") == 2, ((pl.col("k") == k) & (pl.col("g") == g)) | (pl.col("g") == 0)
    )
    print(f"\n2023 as_of_week 2 home term (free, then k={k} g={g:g}):\n{w2.select('fit', 'g', 'prior', 'home')}")


if __name__ == "__main__":
    main()
