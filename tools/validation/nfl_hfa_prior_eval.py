"""Choose the NFL home-field prior (``RatingsConfig.hfa_prior_games`` / ``_seasons`` / ``_taper``) walk-forward.

Early vintages of ``nfl_ratings`` fit the home term from a week or two of games: as of week 2 of
2023 the drive fit put it at -0.26 EPA per drive. ``season_hfa_prior`` pulls it toward the
games-weighted mean of the last ``hfa_prior_seasons`` full-season fits, with the weight of
``hfa_prior_games`` games tapered to 0 by the end of the regular season
(``hfa_prior_weight``: ``(1 - games played / regular-season games) ** hfa_prior_taper``), so a
season's final ratings are the free fit. This script picks all three, walk-forward:

* seasons run in order; season ``s`` only ever sees the table rows of seasons before it, and
  its own full-season fit joins the table after it is scored (no holdout leakage);
* every regular-season vintage the nfl-data ``ratings_weekly`` builder publishes is scored:
  ``as_of_week = W`` for W from 2 to the wild card (the last regular-season week + 1; later
  postseason vintages carry no weight under any candidate), each fit on games
  strictly before week W's first kickoff, through the same private fits and the same
  ``tapered_ratings_config`` ``nfl_ratings`` runs;
* score: RMSE across teams of the vintage's ``adj_net`` / ``fei_net`` against the same season's
  full-season free fit (the best estimate of the level the vintage is after), plus the Spearman of
  the vintage's net difference with week W's realized home margins (out of sample);
* selection, on the tuning seasons only: the play + drive RMSE over every vintage and the full
  season (which the taper leaves free). When it keeps falling as the weight grows (a pinned home
  term is the argmin at the grid edge), the pick is the smallest ``g`` that reaches
  ``GAIN_SHARE`` of the grid's best gain over the free fit, and the ``(k, p)`` with the lowest RMSE
  at that ``g``. The holdout seasons were printed twice before: for an untapered pick (128
  games) and for a week-counted taper over sampled weeks (2048 games, taper 0.1). It is reported on the disjoint
  holdout seasons, early (W = 2, 3, 4), late and full season, against the free fit and against
  the untapered prior (``p = 0`` rows: 128 games / 3 seasons, a reference only).

Seasons are scored in parallel once the table is built: season ``s``'s worker holds only the
table rows before ``s``.

Reads the published nflverse pbp and schedules (network, or ``--cache`` parquet copies); writes
the per-vintage rows to ``--out`` and prints the table rows for ``NFL_SEASON_HFA``.

Usage::

    uv run python tools/validation/nfl_hfa_prior_eval.py --out hfa_eval.parquet --cache pbp_cache
"""

from __future__ import annotations

import argparse
import datetime as dt
import multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse._temporal import as_date
from sportsdataverse.nfl import nfl_prediction_constants as npc
from sportsdataverse.nfl.nfl_loaders import load_nfl_pbp, load_nfl_schedule
from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, as_of_ratings_split, spearman_corr
from sportsdataverse.nfl.nfl_ratings import _RIDGE_INPUT_COLUMNS, _efficiency_fit, _fei_fit, tapered_ratings_config

SEASONS = range(1999, 2026)
TUNE = range(2002, 2018)
HOLDOUT = range(2018, 2026)
EARLY = (2, 3, 4)
FULL = 99  # the full-season fit (REG + POST): its RMSE is the shift from the free fit itself
GAMES = (128.0, 256.0, 512.0, 1024.0, 2048.0, 4096.0, 16384.0, 65536.0)
PRIOR_SEASONS = (1, 3, 5)
TAPERS = (0.1, 0.25, 0.5, 1.0, 2.0, 4.0)
GAIN_SHARE = 0.99  # of the best tuning RMSE gain over the free fit: past it the curve is flat
UNTAPERED = (3, 128.0)  # the constant prior first built for NM-0306: a p = 0 reference row
FITS = {"play": ("adj_net", _efficiency_fit), "drive": ("fei_net", _fei_fit)}


def load(season: int, cache: Path | None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Ridge columns + ``season`` / ``week`` / ``gameday`` for the season's plays, and its completed games."""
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
    plays = plays.join(sched.select("game_id", "season", "week", "gameday"), on="game_id", how="left")
    done = sched.filter(pl.col("result").is_not_null())
    return plays, done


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


def _configs() -> list[tuple[int, float, float]]:
    """(k, g, p): the free fit (g = 0), the untapered reference (p = 0) and the tapered grid."""
    return [(PRIOR_SEASONS[0], 0.0, 1.0), (*UNTAPERED, 0.0)] + [
        (k, g, p) for k in PRIOR_SEASONS for g in GAMES for p in TAPERS
    ]


def season_rows(season: int, plays: pl.DataFrame, done: pl.DataFrame, table: dict) -> list[dict]:
    """Every (week, fit, k, g, p) vintage of one season, scored; ``table`` holds the seasons before it."""
    npc.NFL_SEASON_HFA.clear()
    npc.NFL_SEASON_HFA.update({yr: v for yr, v in table.items() if yr < season})
    free = RatingsConfig(hfa_prior_games=0.0)
    finals = {fit: fn(plays, free, None)[0] for fit, (_, fn) in FITS.items()}
    rows = []
    for week in (*range(2, npc.nfl_regular_season_weeks(season) + 2), FULL):
        games = done.filter(pl.col("week") == week)
        if week != FULL and games.height < 4:
            continue
        cutoff: dt.date = games["gameday"].min() if week != FULL else dt.date(season + 1, 6, 1)
        prior_plays = as_of_ratings_split(plays, cutoff)
        n_games = prior_plays["game_id"].n_unique()
        for k, g, p in _configs():
            cfg = RatingsConfig(hfa_prior_games=g, hfa_prior_seasons=k, hfa_prior_taper=p or 1.0)
            prior = npc.season_hfa_prior(season, cfg) or (None, None)
            fit_cfg = cfg if p == 0.0 else tapered_ratings_config(cfg, prior_plays, done)
            weight = fit_cfg.hfa_prior_games
            for i, (fit, (col, fn)) in enumerate(FITS.items()):
                rating, home = fn(prior_plays, fit_cfg, prior[i])
                rmse, rho = score(rating, finals[fit], games, col)
                rows.append(
                    {"season": season, "week": week, "games_fit": n_games, "fit": fit, "k": k, "g": g, "p": p}
                    | {"weight": weight, "prior": prior[i], "home": home, "rmse": rmse, "rho": rho}
                )
    return rows


def _season_job(args: tuple[int, Path | None, dict]) -> list[dict]:
    season, cache, table = args
    plays, done = load(season, cache)
    return season_rows(season, plays, done, table)


def paired(
    df: pl.DataFrame,
    fit: str,
    cand: tuple[int, float, float],
    seasons: range,
    weeks: tuple[int, ...],
    metric: str,
    base: tuple[int, float, float] | None = None,
) -> str:
    """Mean ``metric`` of ``cand`` (k, g, p) minus ``base`` (default the free fit), with a season-clustered t.

    A season's vintages share its prior, its target and (week W holds weeks before W) its games, so
    the season is the unit: the per-season mean differences give the SE.
    """
    sel = df.filter(pl.col("fit") == fit, pl.col("season").is_in(list(seasons)), pl.col("week").is_in(list(weeks)))

    def pick(c: tuple[int, float, float] | None) -> pl.DataFrame:
        if c is None:
            return sel.filter(pl.col("g") == 0.0)
        return sel.filter(pl.col("k") == c[0], pl.col("g") == c[1], pl.col("p") == c[2])

    b = pick(base).select("season", "week", pl.col(metric).alias("b"))
    d = pick(cand).join(b, on=["season", "week"]).drop_nans([metric, "b"])
    per = d.group_by("season").agg((pl.col(metric) - pl.col("b")).mean().alias("diff"))["diff"].to_numpy()
    se = per.std(ddof=1) / np.sqrt(len(per))
    t = per.mean() / se if se > 0 else float("nan")
    name = "free" if base is None else "k={} g={:g} p={:g}".format(*base)
    return f"{name} {d['b'].mean():.4f} -> {d[metric].mean():.4f} ({per.mean():+.4f}, t={t:.1f}, {len(per)} seasons)"


def main(argv: list[str] | None = None) -> None:
    """Run the walk-forward, print the table rows and the before/after summary."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cache", type=Path, default=None)
    ap.add_argument("--workers", type=int, default=6)
    args = ap.parse_args(argv)
    if args.cache:
        args.cache.mkdir(parents=True, exist_ok=True)
    # the table first: each season's free full-season fit, in order (the first output)
    free = RatingsConfig(hfa_prior_games=0.0)
    table: dict[int, tuple[int, float, float]] = {}
    for season in SEASONS:
        plays, _ = load(season, args.cache)
        _, h_play = _efficiency_fit(plays, free, None)
        _, h_drive = _fei_fit(plays, free, None)
        table[season] = (plays["game_id"].n_unique(), round(h_play, 5), round(h_drive, 5))
        print(f"    {season}: {table[season]},", flush=True)
    # then every season after the first, each worker seeing only the rows before its season
    jobs = [(s, args.cache, table) for s in SEASONS if s > SEASONS.start]
    with ProcessPoolExecutor(max_workers=args.workers, mp_context=mp.get_context("spawn")) as ex:
        rows = [r for part in ex.map(_season_job, jobs) for r in part]
    df = pl.DataFrame(rows)
    df.write_parquet(args.out)
    # Selection: every vintage the tuning seasons publish (weeks 2 to the wild card, and the full season) counts.
    # Only the tapered grid and the free fit compete: the untapered reference does not reach 0.
    tune = (
        df.filter(pl.col("season").is_in(list(TUNE)), (pl.col("p") > 0) | (pl.col("g") == 0))
        .group_by("fit", "k", "g", "p")
        .agg(pl.col("rmse").mean())
        .group_by("k", "g", "p")
        .agg(pl.col("rmse").sum())
        .sort("rmse")
    )
    print(f"\ntuning {TUNE.start}-{TUNE.stop - 1}, all vintages, play + drive mean RMSE:\n{tune.head(12)}")
    free_rmse = float(tune.filter(pl.col("g") == 0)["rmse"][0])
    bar = free_rmse - GAIN_SHARE * (free_rmse - float(tune["rmse"].min()))
    pick = tune.filter(pl.col("g") > 0, pl.col("rmse") <= bar).sort("g", "rmse")
    best = (int(pick["k"][0]), float(pick["g"][0]), float(pick["p"][0]))
    print(f"free {free_rmse:.7f}; {GAIN_SHARE:.0%} of the best gain is <= {bar:.7f}; pick {best}")
    print(tune.filter(pl.col("g") == best[1]).sort("rmse"))
    ref = (*UNTAPERED, 0.0)
    for fit in FITS:
        for label, seasons, weeks in (
            ("holdout early", HOLDOUT, EARLY),
            ("holdout mid (5-15)", HOLDOUT, tuple(range(5, 16))),
            ("holdout end (16 to the wild card)", HOLDOUT, (16, 17, 18, 19)),
            ("holdout full season", HOLDOUT, (FULL,)),
            ("tuning early", TUNE, EARLY),
        ):
            for metric in ("rmse",) if weeks == (FULL,) else ("rmse", "rho"):
                print(f"  {fit} {best} {label} {metric}: {paired(df, fit, best, seasons, weeks, metric)}")
                print(f"  {fit} {best} {label} {metric}: {paired(df, fit, best, seasons, weeks, metric, ref)}")
    pick = (pl.col("k") == best[0]) & (pl.col("g") == best[1]) & (pl.col("p") == best[2])
    w2 = df.filter(pl.col("season") == 2023, pick).sort("fit", "week")
    with pl.Config(tbl_rows=60):
        print(f"\n2023 home term by vintage, {best}:\n{w2.select('fit', 'week', 'weight', 'prior', 'home')}")
    # the largest move of the home term from one published vintage to the next (the release step)
    step = (
        df.filter(pick, pl.col("season").is_in(list(HOLDOUT)), pl.col("week") != FULL)
        .sort("season", "fit", "week")
        .with_columns(jump=pl.col("home").diff().abs().over("season", "fit"))
        .group_by("fit")
        .agg(pl.col("jump").max(), pl.col("jump").mean().alias("mean_jump"))
    )
    print(f"\nholdout week-to-week home-term moves, {best}:\n{step}")


if __name__ == "__main__":
    main()
