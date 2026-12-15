"""Gates for the ``cfb_resume`` D4-D7 metrics (win / loss quality, dominance, capped-margin ratings, intervals).

Reads a local cfb-data checkout (``cfb/pbp/parquet``, ``cfb/cfb_schedules/parquet``); decisions use 2014-2023 and
2024-2025 are reported separately. One subcommand per metric, each writing CSVs to ``--out``:

* ``d4`` -- Spearman of ``win_quality`` / ``loss_quality`` with the selection-day committee ranking against ``wins_above_fixed_rating``
  (the D1-D3 committee gate, unchanged: ratings and records from games before the ranking date, season-resampling
  bootstrap of the mean difference). Needs the cached ``cfp_<season>.json`` rankings in ``--cache`` and the cfb-data
  ``python/`` package (``prepare_plays_input``).
* ``d5`` -- split-half Spearman-Brown of ``adj_dominance`` (odd vs even games of each team, offense and defense sides
  refit on their own halves); next-season Pearson of ``adj_dominance`` and of ``adj_net``.
* ``d6`` -- the capped-margin cap by 5-fold CV per variant, then the walk-forward next-week MAE against the shipped
  predictor (the adjusted-EPA fit through week w-1, ``PredictConfig`` modern).
* ``d7`` -- the coverage of the 80% interval from each team's odd games over its even-game refit.

Results, 2014-2023 (2026-11-29, each scored once): D4 ``win_quality`` -0.019 vs ``wins_above_fixed_rating`` (then ``wab``) [-0.065, +0.020] and
``loss_quality`` -0.116 [-0.155, -0.079], both FAIL (they split ``wins_above_bubble``); D5 SB mean 0.751, min 0.608,
PASS, next-season Pearson 0.638 vs ``adj_net`` 0.664; D6 cap 28 for both variants, walk-forward MAE delta vs shipped
pooled -0.180 [-0.344, -0.028] (in-sample for the cap; 2024-2025 -0.082 [-0.332, +0.158]), FBS-only +0.518
[+0.172, +0.885]; D7 coverage 0.489, FAIL.

Usage::

    PYTHONPATH=<sdv-py checkout> python -m tools.validation.cfb_resume_gates d5 --data-root <cfb-data> --out <dir>
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import spearmanr

import tools.validation.cfb_garbage_rule_walkforward as wf
from sportsdataverse.cfb.cfb_adjusted_epa import _ADJ_REQUIRED, _prepare
from sportsdataverse.cfb.cfb_prediction_constants import get_constants
from sportsdataverse.cfb.cfb_ratings import efficiency_ratings
from sportsdataverse.cfb.cfb_resume import (
    _capped_margin_ratings,
    _fit_strengths,
    _net_intervals,
    _normalize_schedule,
    _resume_core,
    _team_games,
    dominance_ratings,
)

TRAIN, HOLDOUT = list(range(2014, 2024)), [2024, 2025]
CAPS = (14.0, 17.0, 21.0, 24.0, 28.0)
SEED = 20261129
#: ESPN files the 2014 final committee ranking without a date; selection day was Sunday 2014-12-07.
SELECTION_DAY = {2014: "2014-12-07"}


def _paths(root: Path, season: int) -> tuple[Path, Path]:
    return (
        root / f"cfb/pbp/parquet/play_by_play_{season}.parquet",
        root / f"cfb/cfb_schedules/parquet/cfb_schedules_{season}.parquet",
    )


def _use_local(root: Path) -> None:
    """Point the walk-forward harness's loaders at the local parquets."""
    wf.load_cfb_pbp = lambda seasons: pl.read_parquet(_paths(root, seasons[0])[0])
    wf.load_cfb_schedule = lambda seasons: pl.read_parquet(_paths(root, seasons[0])[1])


def _clean(p: pl.DataFrame, extra: tuple[str, ...] = ()) -> pl.DataFrame:
    """The shipped kept plays (``_prepare``, margin rule) of the harness's FBS-vs-FBS plays."""
    p = p.drop("garbage_time", "hfa", "abs_score_diff")
    clean = _prepare(p, (*_ADJ_REQUIRED, *extra), None)[1]
    return clean.filter(*(pl.col(c).is_not_null() for c in extra)) if extra else clean


def _parity(games: pl.DataFrame) -> pl.DataFrame:
    """``game_id, team_id, odd``: each team's games by (season type, week, game id), the first odd."""
    tg = pl.concat(
        [games.select("game_id", "_order", team_id="home_id"), games.select("game_id", "_order", team_id="away_id")]
    )
    return tg.sort("team_id", "_order", "game_id").select(
        "game_id", "team_id", odd=(pl.int_range(pl.len()).over("team_id") % 2) == 0
    )


def _half_games(clean: pl.DataFrame, parity: pl.DataFrame, odd: bool, resp: str) -> pl.DataFrame:
    """Per team-game adjusted values from one half: the offense side refit on the plays whose offense is in its
    ``odd`` games, the defense side on those whose defense is."""
    assert (
        clean.schema["game_id"] == parity.schema["game_id"] and clean.schema["pos_team_id"] == parity.schema["team_id"]
    )
    half = parity.filter(pl.col("odd") == odd).drop("odd")
    sides = []
    for side, col in (("adj_off", "pos_team_id"), ("adj_def", "def_pos_team_id")):
        plays = clean.join(half.rename({"team_id": col}), on=["game_id", col], how="semi")
        offense, defense = _fit_strengths(plays, resp)
        g = _team_games(plays, offense, defense, resp)
        sides.append(g.join(half, on=["game_id", "team_id"], how="semi").select("game_id", "team_id", side))
    return sides[0].join(sides[1], on=["game_id", "team_id"], how="full", coalesce=True)


def _bootstrap_mean(x: np.ndarray, rng: np.random.Generator, n: int = 2000) -> tuple[float, float]:
    boot = np.array([rng.choice(x, len(x)).mean() for _ in range(n)])
    return float(np.quantile(boot, 0.025)), float(np.quantile(boot, 0.975))


def d4(root: Path, cache: Path, out: Path) -> None:
    """Win / loss quality vs the selection-day committee ranking, against ``wins_above_fixed_rating`` (legacy ``wab``; the D1-D3 committee gate)."""
    sys.path.insert(0, str(root / "python"))
    from cfb_data_build.summaries_input import prepare_plays_input

    cols = {"wins_above_fixed_rating": True, "win_quality": True, "loss_quality": False}  # True when larger is better
    rows = []
    for season in [*TRAIN, *HOLDOUT]:
        body = json.loads((cache / f"cfp_{season}.json").read_text())
        ranks = pl.DataFrame(
            [
                {"team_id": r["team"]["$ref"].split("/teams/")[1].split("?")[0], "cfp": r["current"]}
                for r in body["ranks"]
            ],
            schema={"team_id": pl.Utf8, "cfp": pl.Int64},
        )
        cutoff = body.get("date") or SELECTION_DAY[season]
        pbp_path, sched_path = _paths(root, season)
        sched = pl.read_parquet(sched_path)
        games = sched.filter(pl.col("start_date").str.slice(0, 10).str.to_date() < pl.lit(cutoff[:10]).str.to_date())
        plays = prepare_plays_input(pl.read_parquet(pbp_path), sched, season)
        ids = games.select(pl.col("game_id").cast(pl.Utf8))
        assert plays.schema["game_id"] == ids.schema["game_id"]
        ratings = efficiency_ratings(plays.join(ids, on="game_id", how="semi")).select("team_id", "adj_net")
        res = _resume_core(ratings, _normalize_schedule(games), get_constants("modern"), season)
        j = ranks.join(res, on="team_id", how="inner")
        assert j.height >= 25, (season, j.height)
        rec = {"season": season, "ranked": j.height}
        for col, higher in cols.items():
            rho = spearmanr(j["cfp"].to_numpy(), j[col].to_numpy()).statistic
            rec[col] = float(-rho if higher else rho)  # committee rank 1 = best
        rows.append(rec)
        print(rec, flush=True)
    d = pl.DataFrame(rows)
    d.write_csv(out / "d4_by_season.csv")
    train, hold = d.filter(pl.col("season").is_in(TRAIN)), d.filter(pl.col("season").is_in(HOLDOUT))
    rng = np.random.default_rng(20261127)
    summary = []
    for col in ("win_quality", "loss_quality"):
        diff = (train[col] - train["wins_above_fixed_rating"]).to_numpy()
        lo, hi = _bootstrap_mean(diff, rng)
        summary.append(
            {
                "metric": col,
                "train_mean": train[col].mean(),
                "wins_above_fixed_rating_train_mean": train["wins_above_fixed_rating"].mean(),
                "diff_mean": float(diff.mean()),
                "diff_lo95": lo,
                "diff_hi95": hi,
                "holdout_mean": hold[col].mean(),
                "wins_above_fixed_rating_holdout_mean": hold["wins_above_fixed_rating"].mean(),
                "gate": "PASS" if diff.mean() >= 0 else "FAIL",
            }
        )
    s = pl.DataFrame(summary)
    s.write_csv(out / "d4_summary.csv")
    print(s)


def d5(root: Path, out: Path) -> None:
    """Split-half SB of ``adj_dominance``; next-season Pearson of it and of ``adj_net``."""
    _use_local(root)
    rows, full = [], {}
    for season in [*TRAIN, *HOLDOUT]:
        p, games = wf.season_plays(season)
        clean = _clean(p, ("wp_before_naive",))
        parity = _parity(games)
        halves = []
        for odd in (True, False):
            g = _half_games(clean, parity, odd, "wp_before_naive")
            halves.append(g.group_by("team_id").agg(net=pl.col("adj_off").mean() - pl.col("adj_def").mean()))
        h = halves[0].join(halves[1], on="team_id", suffix="_even").drop_nulls()
        r = float(np.corrcoef(h["net"], h["net_even"])[0, 1])
        rows.append({"season": season, "teams": h.height, "r": r, "sb": 2 * r / (1 + r)})
        dom = dominance_ratings(p.drop("garbage_time", "hfa", "abs_score_diff")).select("team_id", "adj_dominance")
        eff = efficiency_ratings(p.drop("garbage_time", "hfa", "abs_score_diff")).select("team_id", "adj_net")
        full[season] = dom.join(eff, on="team_id")
        print(rows[-1], flush=True)
    sb = pl.DataFrame(rows)
    sb.write_csv(out / "d5_split_half.csv")
    nxt = []
    for season in [*TRAIN, *HOLDOUT][:-1]:
        j = full[season].join(full[season + 1], on="team_id", suffix="_next")
        nxt.append(
            {
                "season": season,
                "teams": j.height,
                "adj_dominance": float(np.corrcoef(j["adj_dominance"], j["adj_dominance_next"])[0, 1]),
                "adj_net": float(np.corrcoef(j["adj_net"], j["adj_net_next"])[0, 1]),
                "same_season_dominance_vs_net": float(np.corrcoef(j["adj_dominance"], j["adj_net"])[0, 1]),
            }
        )
    nx = pl.DataFrame(nxt)
    nx.write_csv(out / "d5_next_season.csv")
    tr = sb.filter(pl.col("season").is_in(TRAIN))
    print(sb, nx)
    print(
        f"D5 SB 2014-2023 mean {tr['sb'].mean():.3f} min {tr['sb'].min():.3f}; holdout "
        f"{sb.filter(pl.col('season').is_in(HOLDOUT))['sb'].mean():.3f}; gate "
        f"{'PASS' if tr['sb'].mean() >= 0.6 else 'FAIL'}"
    )
    nt = nx.filter(pl.col("season").is_in(TRAIN[:-1]))
    print(
        f"next-season 2014-2022 mean: adj_dominance {nt['adj_dominance'].mean():.3f} adj_net {nt['adj_net'].mean():.3f}"
    )


def _schedule(root: Path, season: int) -> pl.DataFrame:
    sched = _normalize_schedule(pl.read_parquet(_paths(root, season)[1]))
    assert "postseason" in sched["season_type"].to_list(), (
        season
    )  # spring, offseason and bowls go after the regular season
    return sched.with_columns(
        _order=pl.col("week") + pl.when(pl.col("season_type") != "regular").then(100).otherwise(0)
    )


def _predict(games: pl.DataFrame, ratings: pl.DataFrame, hfa: float) -> pl.DataFrame:
    h = ratings.rename({"team_id": "home_team_id", "rating": "_h"})
    a = ratings.rename({"team_id": "away_team_id", "rating": "_a"})
    return (
        games.join(h, on="home_team_id")
        .join(a, on="away_team_id")
        .with_columns(
            pred=pl.col("_h") - pl.col("_a") + hfa * (~pl.col("neutral_site").fill_null(False)).cast(pl.Float64)
        )
    )


def d6(root: Path, out: Path) -> None:
    """Cap per variant by 5-fold CV (2014-2023), then the walk-forward next-week MAE against the shipped predictor."""
    rng = np.random.default_rng(SEED)
    errs = []
    for season in TRAIN:
        sched = _schedule(root, season).filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
        sched = sched.with_columns(_fold=pl.Series(rng.integers(0, 5, sched.height)))
        fbs = (pl.col("home_division") == "fbs") & (pl.col("away_division") == "fbs")
        for variant in ("pooled", "fbs"):
            for cap in CAPS:
                for k in range(5):
                    ratings, hfa = _capped_margin_ratings(
                        sched.filter(pl.col("_fold") != k), None, cap, fbs_only=variant == "fbs"
                    )
                    test = _predict(sched.filter((pl.col("_fold") == k) & fbs), ratings, hfa)
                    e = (test["home_score"] - test["away_score"] - test["pred"]).abs()
                    errs.append({"season": season, "variant": variant, "cap": cap, "n": e.len(), "abs_sum": e.sum()})
        print(season, flush=True)
    cv = (
        pl.DataFrame(errs)
        .group_by("variant", "cap")
        .agg(mae=pl.col("abs_sum").sum() / pl.col("n").sum(), n=pl.col("n").sum())
        .sort("variant", "cap")
    )
    cv.write_csv(out / "d6_cv.csv")
    best = {v: cv.filter(pl.col("variant") == v).sort("mae", "cap")["cap"][0] for v in ("pooled", "fbs")}
    print(cv, best, flush=True)

    _use_local(root)
    cfg = get_constants("modern")
    preds = []
    for season in [*TRAIN, *HOLDOUT]:
        p, games = wf.season_plays(season)
        sched = _schedule(root, season)
        for w in sorted(games["_order"].unique().to_list())[2:]:
            if w < 4:
                continue
            prior = p.filter(pl.col("_order") < w)
            r = wf._ratings(prior, prior.filter(wf._FITS["margin"]), True).select("team_id", "net")
            week = (
                games.filter(pl.col("_order") == w)
                .join(r.rename({"team_id": "home_id", "net": "h"}), on="home_id")
                .join(r.rename({"team_id": "away_id", "net": "a"}), on="away_id")
                .select(
                    "game_id",
                    "margin",
                    home_team_id="home_id",
                    away_team_id="away_id",
                    shipped=cfg.net_points_scale * (pl.col("h") - pl.col("a")) + cfg.hfa_points * pl.col("home"),
                    neutral_site=pl.col("home") == 0,
                )
            )
            before = sched.filter(pl.col("_order") < w)
            for variant, cap in best.items():
                ratings, hfa = _capped_margin_ratings(before, None, cap, fbs_only=variant == "fbs")
                week = week.join(
                    _predict(week, ratings, hfa).select("game_id", pl.col("pred").alias(variant)),
                    on="game_id",
                    how="left",
                )
            preds.append(week.with_columns(season=pl.lit(season), _order=pl.lit(w)))
        print(season, flush=True)
    pr = pl.concat(preds, how="diagonal_relaxed").drop_nulls("shipped")
    pr.write_csv(out / "d6_walkforward_preds.csv")
    err = pr.with_columns((pl.col(c) - pl.col("margin")).abs().alias(f"e_{c}") for c in ("shipped", "pooled", "fbs"))
    brng, rows = np.random.default_rng(7), []
    scopes = [(str(s), [s]) for s in [*TRAIN, *HOLDOUT]] + [("2014-2023", TRAIN), ("2024-2025", HOLDOUT)]
    for scope, seasons in scopes:
        row: dict[str, object] = {"scope": scope}
        for v in ("pooled", "fbs"):  # each variant paired with shipped on the games both predict
            df = err.filter(pl.col("season").is_in(seasons)).drop_nulls(v)
            row[f"n_{v}"], row[f"mae_shipped_{v}"], row[f"mae_{v}"] = (
                df.height,
                df["e_shipped"].mean(),
                df[f"e_{v}"].mean(),
            )
            if df.height == 0:
                continue
            c = df.with_columns(d=pl.col(f"e_{v}") - pl.col("e_shipped")).group_by("season", "_order")
            c = c.agg(s=pl.col("d").sum(), n=pl.len())
            s_, n_ = c["s"].to_numpy(), c["n"].to_numpy()
            idx = brng.integers(0, len(s_), size=(2000, len(s_)))
            lo, hi = np.percentile(s_[idx].sum(1) / n_[idx].sum(1), [2.5, 97.5])
            row[f"delta_{v}"] = f"{s_.sum() / n_.sum():+.3f} [{lo:+.3f}, {hi:+.3f}]"
        rows.append(row)
    s = pl.DataFrame(rows)
    s.write_csv(out / "d6_walkforward.csv")
    with pl.Config(tbl_rows=20, tbl_width_chars=200):
        print(s)


def d7(root: Path, out: Path) -> None:
    """Coverage of each team's odd-game 80% interval over its even-game refit, 2014-2023."""
    _use_local(root)
    rows = []
    for season in [*TRAIN, *HOLDOUT]:
        p, games = wf.season_plays(season)
        clean, parity = _clean(p), _parity(games)
        odd = _net_intervals(_half_games(clean, parity, True, "EPA"), 500, 0.8, SEED)
        even = _net_intervals(_half_games(clean, parity, False, "EPA"), 500, 0.8, SEED)
        j = odd.join(even.select("team_id", "games", even="adj_net"), on="team_id", suffix="_even").filter(
            (pl.col("games") >= 2) & (pl.col("games_even") >= 2)
        )
        j = j.drop_nulls(["adj_net_lo", "adj_net_hi", "even"])
        covered = j.select(((pl.col("even") >= pl.col("adj_net_lo")) & (pl.col("even") <= pl.col("adj_net_hi"))).sum())
        rows.append({"season": season, "teams": j.height, "covered": covered.item()})
        print(rows[-1], flush=True)
    d = pl.DataFrame(rows).with_columns(coverage=pl.col("covered") / pl.col("teams"))
    d.write_csv(out / "d7_coverage.csv")
    tr = d.filter(pl.col("season").is_in(TRAIN))
    cov = tr["covered"].sum() / tr["teams"].sum()
    ho = d.filter(pl.col("season").is_in(HOLDOUT))
    print(d)
    print(
        f"D7 coverage 2014-2023 {cov:.3f} ({tr['covered'].sum()}/{tr['teams'].sum()}); holdout "
        f"{ho['covered'].sum() / ho['teams'].sum():.3f}; gate {'PASS' if 0.75 <= cov <= 0.85 else 'FAIL'}"
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="cfb_resume_gates")
    ap.add_argument("gate", choices=("d4", "d5", "d6", "d7"))
    ap.add_argument("--data-root", type=Path, required=True, help="a cfb-data checkout")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cache", type=Path, help="d4: directory holding cfp_<season>.json")
    a = ap.parse_args(argv)
    a.out.mkdir(parents=True, exist_ok=True)
    if a.gate == "d4":
        d4(a.data_root, a.cache, a.out)
    else:
        {"d5": d5, "d6": d6, "d7": d7}[a.gate](a.data_root, a.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
