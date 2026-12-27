"""Is points the right thing for RAPM's ridge to be fitted on? (ACC-2026-0201, item 3.5)

Our NBA RAPM is a ridge on the points of a possession, a number that is only ever 0, 1, 2 or 3. Damoulaki,
Ntzoufras and Pelechrinis (2024, arXiv 2406.09895) fit the four outcomes as classes instead, a penalized
multinomial logit, turn the class probabilities back into expected points, and report that ridge loses on one
season (2021-22). One season is one measurement, so this asks the same question of our own possessions, on
games neither model saw.

Rule, written before any number below was computed
--------------------------------------------------
* **Data.** The ``nba_stats_possessions`` release, regular seasons, the rows our RAPM fits on (the games of
  ``nba_factor_rapm_rows``, possessions with all ten players known). A season is named by its ending year. 2001 to
  2003 choose the multinomial penalty; 2005 to 2013 are scored, once. 2004 is left out (its possessions are known to disagree with the
  box scores), and 2014 onward is not touched.
* **Ridge.** As shipped: ``ridge_rapm_coef`` at ``RAPM_PENALTY["00"]``. That penalty was chosen on every
  season since 1997, the scored ones included, which can only help the ridge here.
* **Multinomial.** Classes 0, 1, 2 and 3 or more; the same offense and defense indicators, one L2 penalty, free
  intercepts. A prediction is the sum of class probability times class value, where the last class is worth its
  mean points in the training games. The penalty is the grid value (250 to 16,000, doubling) with the lowest
  held-out squared error pooled over 2001 to 2003. A pick at an end of the grid extends the grid that way.
* **Split.** Five folds of whole games inside each season, the same folds for both models.
* **Measure.** Squared error of the points of a held-out possession. The gain is ridge minus multinomial, with a
  95% range from resampling whole games within season (2,000 draws).
* **Pass**, all three: the range of the pooled gain is above zero; the multinomial is better in at least seven of
  the nine seasons; and the gain is at least 5% of what the ridge itself gains over predicting the training mean
  for everyone. The last one is the size that would be worth a new scale on a published rating.
* **Also reported, not part of the pass:** the error of a held-out game's points margin, and how far the two
  rankings agree (Spearman, players with 1,000 offensive possessions).
* **Whatever the result,** nothing published changes here. A pass is a reason to ask for a refit; a fail closes
  the question for these seasons, and the penalty is not adjusted and scored again on them.

Not covered: the lasso penalty of the paper. A lasso zero cannot be told from a player who is exactly average,
so it would need a rule for how to print it before it could be a candidate.

Result, 2026-12-26: a fail on all three checks. The ridge stays.

* The multinomial (penalty 500, inside the grid) is worse in all nine seasons. Pooled gain, squared error per
  possession times 10,000: -1.74, 95% range -2.24 to -1.25. The ridge itself gains 25.6 over the training mean, so
  the multinomial gives back 6.8% of that.
* Its miss on a held-out game's margin is larger every season too, by 0.07 to 0.16 points on 11.9 to 12.7.
* The two rankings agree closely (Spearman 0.93 to 0.95), but the multinomial spreads players wider (2.35 to 2.64
  points per 100 against 1.76 to 1.97).
* Looked at after scoring, not part of the rule: it also loses to the ridge in the three seasons its own penalty was
  chosen on (-1.18 to -1.60), so the loss is not a penalty that failed to carry over.

This does not contradict the paper, whose model has a lasso and whose season (2021-22) is outside these. It says the
change of response alone, with an L2 penalty, does not help our possessions. 2005 to 2013 are used up for this question.

Usage::

    uv run python tools/models/rapm_response_family/compare.py tune --season 2001
    uv run python tools/models/rapm_response_family/compare.py score --season 2005
    uv run python tools/models/rapm_response_family/compare.py summary
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression

from sportsdataverse.nba import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_player_factor_rapm import nba_factor_rapm_rows
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design, ridge_rapm_coef

HERE = Path(__file__).resolve().parent
TUNE_SEASONS = (2001, 2002, 2003)
SCORE_SEASONS = tuple(range(2005, 2014))
GRID = tuple(250.0 * 2**k for k in range(7))
FOLDS = 5
SEED = 20261226
DRAWS = 2000
LAST_CLASS = 3
MIN_POSS = 1000
#: Pass rule: seasons won, and the share of the ridge's own gain over the training mean.
MIN_SEASONS = 7
MIN_SHARE = 0.05


def game_folds(games: np.ndarray, seed: int) -> np.ndarray:
    """One fold number per row, whole games together, fold sizes even in games."""
    ids, row = np.unique(games, return_inverse=True)
    fold = np.arange(len(ids)) % FOLDS
    np.random.default_rng(seed).shuffle(fold)
    return fold[row]


def ridge_predict(x: Any, y: np.ndarray, x_new: Any, penalty: float) -> np.ndarray:
    """Expected points of ``x_new`` from the shipped ridge."""
    coef = ridge_rapm_coef(x, y, penalty)
    mean = np.asarray(x.mean(axis=0)).ravel()
    return y.mean() + x_new @ coef - mean @ coef


def fit_multinomial(x: Any, y: np.ndarray, penalty: float) -> tuple[LogisticRegression, np.ndarray]:
    """The L2 multinomial logit of the point classes, and what each class is worth."""
    cls = np.clip(y, 0, LAST_CLASS).astype(int)
    model = LogisticRegression(C=1.0 / penalty, solver="lbfgs", tol=1e-6, max_iter=5000).fit(x, cls)
    if int(np.max(model.n_iter_)) >= 5000:
        raise RuntimeError(f"the multinomial fit did not converge at penalty {penalty:g}")
    value = np.array([y[cls == k].mean() for k in model.classes_])
    return model, value


def multinomial_predict(x: Any, y: np.ndarray, x_new: Any, penalty: float) -> np.ndarray:
    """Expected points of ``x_new`` from the multinomial fit."""
    model, value = fit_multinomial(x, y, penalty)
    return model.predict_proba(x_new) @ value


def multinomial_rating(x: Any, y: np.ndarray, penalty: float) -> np.ndarray:
    """Each player's points per 100 in an otherwise average lineup: offense plus defense."""
    model, value = fit_multinomial(x, y, penalty)
    base = model.intercept_ + np.asarray(x.mean(axis=0)).ravel() @ model.coef_.T

    def points(eta: np.ndarray) -> np.ndarray:
        p = np.exp(eta - eta.max(axis=1, keepdims=True))
        return (p / p.sum(axis=1, keepdims=True)) @ value

    effect = points(base + model.coef_.T) - points(base[None, :])
    half = len(effect) // 2
    return 100.0 * (effect[:half] - effect[half:])


def season_rows(season: int) -> pl.DataFrame:
    """The possessions our RAPM fits on, for the season ending in ``season``."""
    poss, schedule = load_nba_stats_possessions(season - 1), load_nba_stats_schedules(season - 1)
    games = nba_factor_rapm_rows(poss, schedule, "regular-season")["game_id"].unique()
    slots = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]
    rows = poss.with_columns(pl.col("game_id").cast(pl.String)).filter(pl.col("game_id").is_in(games.implode()))
    return rows.drop_nulls(slots).select("game_id", "offense_team_id", "points", *slots)


def held_out(rows: pl.DataFrame, season: int, predictors: dict[str, Any]) -> pl.DataFrame:
    """Every possession with each model's prediction from the folds that did not hold its game."""
    x, y, _ = build_rapm_design(rows)
    fold = game_folds(rows["game_id"].to_numpy(), SEED + season)
    out = {name: np.empty(len(y)) for name in predictors}
    for k in range(FOLDS):
        train, test = np.flatnonzero(fold != k), np.flatnonzero(fold == k)
        for name, predict in predictors.items():
            out[name][test] = predict(x[train], y[train], x[test])
    return rows.select("game_id", "offense_team_id", "points").with_columns(
        **{name: pl.Series(v) for name, v in out.items()}
    )


def by_game(pred: pl.DataFrame, names: list[str]) -> pl.DataFrame:
    """Per game: possessions, each model's summed squared error, and each model's miss on the margin."""
    first = pl.col("offense_team_id") == pl.col("offense_team_id").min().over("game_id")
    sign = pl.when(first).then(1.0).otherwise(-1.0)
    return (
        pred.with_columns(sign=sign)
        .group_by("game_id")
        .agg(
            n=pl.len(),
            **{f"se_{m}": ((pl.col("points") - pl.col(m)) ** 2).sum() for m in names},
            **{f"margin_{m}": ((pl.col("points") - pl.col(m)) * pl.col("sign")).sum() for m in names},
        )
        .sort("game_id")
    )


def tune(season: int) -> dict[str, Any]:
    """Held-out squared error of every grid penalty in one tuning season."""
    if season not in TUNE_SEASONS:
        raise ValueError(f"{season} is not a tuning season")
    grid = {f"{p:g}": (lambda x, y, z, p=p: multinomial_predict(x, y, z, p)) for p in GRID}
    games = by_game(held_out(season_rows(season), season, grid), list(grid))
    return {"season": season, "n": int(games["n"].sum()), "sse": {g: float(games[f"se_{g}"].sum()) for g in grid}}


def pick_penalty() -> float:
    """The grid penalty with the lowest error pooled over the tuning seasons."""
    runs = [json.loads((HERE / f"tune_{s}.json").read_text()) for s in TUNE_SEASONS]
    total = {g: sum(r["sse"][g] for r in runs) for g in runs[0]["sse"]}
    best = float(min(total, key=lambda g: total[g]))
    if best in (min(map(float, total)), max(map(float, total))):
        raise RuntimeError(f"penalty {best:g} is at an end of the grid: extend GRID and tune again")
    return best


def score(season: int) -> tuple[dict[str, Any], pl.DataFrame]:
    """One scored season: held-out errors by game, and how far the two rankings agree."""
    if season not in SCORE_SEASONS:
        raise ValueError(f"{season} is not a scored season")
    penalty, ridge = pick_penalty(), RAPM_PENALTY["00"]
    rows = season_rows(season)
    pred = held_out(
        rows,
        season,
        {
            "mean": lambda x, y, z: np.full(z.shape[0], y.mean()),
            "ridge": lambda x, y, z: ridge_predict(x, y, z, ridge),
            "multinomial": lambda x, y, z: multinomial_predict(x, y, z, penalty),
        },
    )
    x, y, pids = build_rapm_design(rows)
    coef = ridge_rapm_coef(x, y, ridge)
    half = len(pids)
    ratings = pl.DataFrame(
        {
            "poss": np.asarray(x.sum(axis=0)).ravel()[:half],
            "ridge": 100.0 * (coef[:half] - coef[half:]),
            "multinomial": multinomial_rating(x, y, penalty),
        }
    ).filter(pl.col("poss") >= MIN_POSS)
    info = {
        "season": season,
        "penalty": penalty,
        "players": ratings.height,
        "spearman": ratings.select(pl.corr("ridge", "multinomial", method="spearman")).item(),
        "sd_ridge": ratings["ridge"].std(),
        "sd_multinomial": ratings["multinomial"].std(),
    }
    return info, by_game(pred, ["mean", "ridge", "multinomial"]).with_columns(season=pl.lit(season))


def summarize(games: pl.DataFrame, draws: int = DRAWS) -> dict[str, Any]:
    """The pass rule over the scored seasons' per-game errors. Errors are per possession, times 10,000."""
    gain = 1e4 * (games["se_ridge"] - games["se_multinomial"]).to_numpy()
    ridge_gain = 1e4 * (games["se_mean"] - games["se_ridge"]).to_numpy()
    n, season = games["n"].to_numpy().astype(float), games["season"].to_numpy()
    rng = np.random.default_rng(SEED)
    top, bottom = np.zeros(draws), np.zeros(draws)
    seasons = {}
    for s in np.unique(season):
        at = np.flatnonzero(season == s)
        pick = at[rng.integers(0, len(at), (draws, len(at)))]
        top += gain[pick].sum(axis=1)
        bottom += n[pick].sum(axis=1)
        g = games.filter(pl.col("season") == int(s))
        seasons[int(s)] = {
            "gain": gain[at].sum() / n[at].sum(),
            "ridge_over_mean": ridge_gain[at].sum() / n[at].sum(),
            **{f"margin_rmse_{m}": float((g[f"margin_{m}"] ** 2).mean() ** 0.5) for m in ("ridge", "multinomial")},
        }
    pooled, over_mean = gain.sum() / n.sum(), ridge_gain.sum() / n.sum()
    low, high = np.quantile(top / bottom, [0.025, 0.975])
    won = int(sum(v["gain"] > 0 for v in seasons.values()))
    checks = {
        "range_above_zero": bool(low > 0),
        "seasons_won": bool(won >= MIN_SEASONS),
        "worth_it": bool(pooled >= MIN_SHARE * over_mean),
    }
    return {
        "gain": pooled,
        "low": low,
        "high": high,
        "won": won,
        "of": len(seasons),
        "ridge_over_mean": over_mean,
        "share": pooled / over_mean,
        "checks": checks,
        "passed": all(checks.values()),
        "seasons": seasons,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=["tune", "score", "summary"])
    parser.add_argument("--season", type=int)
    parser.add_argument("--work", type=Path, default=Path("/tmp/rapm_response_family"), help="per-game errors")
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    if args.step == "tune":
        (HERE / f"tune_{args.season}.json").write_text(json.dumps(tune(args.season), indent=1) + "\n")
        return
    if args.step == "score":
        info, games = score(args.season)
        games.write_parquet(args.work / f"games_{args.season}.parquet")
        (args.work / f"info_{args.season}.json").write_text(json.dumps(info))
        return
    result = summarize(pl.concat([pl.read_parquet(args.work / f"games_{s}.parquet") for s in SCORE_SEASONS]))
    result["ratings"] = [json.loads((args.work / f"info_{s}.json").read_text()) for s in SCORE_SEASONS]
    (HERE / "result.json").write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k not in ("seasons", "ratings")}, indent=1))


if __name__ == "__main__":
    main()
