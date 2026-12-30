"""Choose, score and bundle the PWHL's live win probability.

Data: the published ``pwhl_pbp``, ``pwhl_schedules`` and ``pwhl_game_info`` files. The game state of each play comes from
:func:`sportsdataverse.pwhl._impact_contract.pwhl_game_state`, the winner from the game info (a shootout counts one
goal). Goal rows that repeat a scoring shot are left out, and so are finished plays (the scorer settles those).

The pregame number is an as-of rating: every game after its season's first 10 regular-season dates is rated on the
earlier games of that season, with an xG model fit on every earlier shot. Other games get home ice alone.

The rule, written down on 2026-12-26 before any model was scored:

* Development games are the 2024 and 2025 seasons, playoffs included. The holdout is 2026 and 2027 to date. It is scored
  once, after the choice.
* The candidates share the NHL model's eight terms and its time floor. From simple to complex: ``nhl`` (the NHL
  coefficients as they are), ``nhl_recalibrated`` (an intercept and a slope on the NHL model's logit), ``ridge_<k>`` (all
  eight refit, pulled toward the NHL's by a penalty worth ``k`` plays) and ``refit`` (all eight refit freely).
  ``score_time`` (score and time only, fit here) and ``pregame`` (the pregame number, never updated) are the baselines,
  not candidates.
* Each candidate gets a log loss from 10-fold cross-validation over whole games, repeated 10 times. The simplest one
  within one standard error of the best is chosen; the standard error is that of the per-game difference from the best.
* On the holdout the chosen model must (1) beat ``pregame`` on log loss with a 95% game-clustered interval below zero,
  (2) be no worse than ``score_time`` on log loss, and (3) have a calibration slope whose 95% game-clustered interval
  holds 1. If a refit fails any of these, or is worse than ``nhl``, the NHL coefficients take its place under the same
  three tests. If those fail too, nothing ships.

Run::

    uv run python tools/models/pwhl_prediction/train_pwhl_in_game_wp.py [--data-dir DIR] [--holdout]

Without ``--holdout`` it stops after the choice. With it, it writes ``sportsdataverse/nhl/models/pwhl_in_game_wp.json``,
``tools/models/pwhl_prediction/in_game_wp_pwhl_holdout.json`` and
``tests/fixtures/pwhl_prediction/in_game_wp_holdout_plays.parquet``, the holdout's game states the test scores again.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize

from sportsdataverse.nhl.nhl_market import (
    _settle_decided,
    _wp_design,
    expected_goals,
    in_game_features,
    win_prob_from_margin,
)
from sportsdataverse.nhl.nhl_prediction_constants import as_of_ratings_split, get_constants
from sportsdataverse.nhl.nhl_team_ratings import adjust_rate_opponent
from sportsdataverse.pwhl._impact_contract import pwhl_game_state
from sportsdataverse.pwhl.pwhl_loaders import load_pwhl_game_info, load_pwhl_pbp, load_pwhl_schedules
from sportsdataverse.pwhl.pwhl_xg_proxy import _game_dates, fit_pwhl_coord_xg, pwhl_team_game_xg_rates

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from tools.models.nhl_prediction.train_in_game_wp import (
    calibration_line,
    finished,
    fit,
    phase,
    reliability,
    scores,
    sigmoid,
)  # noqa: E402

DEV, HOLDOUT = [2024, 2025], [2026, 2027]
BURN_IN_DATES = 10
FOLDS, REPEATS, BOOT, SEED = 10, 10, 1000, 20261226
RIDGE = [30000, 10000, 3000, 1000, 300]
NHL_PATH = ROOT / "sportsdataverse/nhl/models/nhl_in_game_wp.json"
MODEL_PATH = ROOT / "sportsdataverse/nhl/models/pwhl_in_game_wp.json"
REPORT_PATH = ROOT / "tools/models/pwhl_prediction/in_game_wp_pwhl_holdout.json"
FIXTURES = ROOT / "tests/fixtures/pwhl_prediction"
SCORE_TIME = ["score_diff", "score_diff_per_sqrt_time", "sqrt_time"]
ORDER = ["nhl", "nhl_recalibrated", *[f"ridge_{k}" for k in RIDGE], "refit"]


# ---- data ----


def load(data_dir: str | None) -> dict[int, tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]]:
    """Plays, schedule and game info of each season."""
    out = {}
    for s in DEV + HOLDOUT:
        if data_dir:
            out[s] = tuple(
                pl.read_parquet(Path(data_dir) / f"{n}_{s}.parquet") for n in ("pbp", "schedules", "game_info")
            )
        else:
            out[s] = (load_pwhl_pbp(s), load_pwhl_schedules(s), load_pwhl_game_info(s))
    return out


def asof_priors(loaded: dict, season: int) -> pl.DataFrame:
    """The pregame home win probability of a season's games from the ratings of the day before."""
    pbp, sched, info = loaded[season]
    const = get_constants("pwhl")
    shot_columns = ["game_id", "event", "shot_quality", "goal", "x_coord", "y_coord", "date"]
    shots = pl.concat(
        [
            loaded[s][0]
            .with_columns(pl.col("game_id").cast(pl.Int64))
            .join(_game_dates(loaded[s][2]), on="game_id")
            .select(shot_columns)
            for s in loaded
            if s <= season
        ],
        how="vertical_relaxed",
    )
    games = sched.select(pl.col("game_id").cast(pl.Int64), "home_team", "away_team", "game_type").join(
        _game_dates(info), on="game_id"
    )
    regular = sorted(games.filter(pl.col("game_type") == "regular")["date"].unique().to_list())
    rows: list[tuple[int, float]] = []
    # a season still in its first dates has none to rate: its games get home ice alone
    rated = regular[BURN_IN_DATES - 1 :][:1]
    for d in [d for d in sorted(games["date"].unique().to_list()) if rated and d > rated[0]]:
        before = _game_dates(info).filter(pl.col("date") < d)["game_id"].implode()
        model = fit_pwhl_coord_xg(shots.filter(pl.col("date") < d))
        rates = pwhl_team_game_xg_rates(
            pbp.filter(pl.col("game_id").cast(pl.Int64).is_in(before)),
            sched.filter(pl.col("game_id").cast(pl.Int64).is_in(before)),
            game_info=info,
            xg_model=model,
        )
        adj = adjust_rate_opponent(
            as_of_ratings_split(rates, d),
            for_col="xgf",
            against_col="xga",
            hfa=const.hfa,
            avg=const.avg_xgf,
            shrink_k=const.shrink_k,
        )
        teams = {t: (f, a) for t, f, a in adj.select("team", "adj_for", "adj_against").iter_rows()}
        for g in games.filter(pl.col("date") == d).iter_rows(named=True):
            home, away = teams[g["home_team"]], teams[g["away_team"]]
            eh, ea = expected_goals(*home, *away, False, league="pwhl")
            rows.append((g["game_id"], win_prob_from_margin(eh - ea, league="pwhl")))
    return pl.DataFrame(rows, schema={"game_id": pl.Int64, "pregame_asof": pl.Float64}, orient="row")


def season_plays(loaded: dict, season: int) -> pl.DataFrame:
    """Every play's game state with the winner and the pregame number, without the rows that repeat a goal."""
    pbp, _, info = loaded[season]
    # NHL plays have event types the shared helpers do not read here
    plays = pwhl_game_state(pbp).with_columns(event=pbp["event"], season=pl.lit(season))
    winner = info.select(
        pl.col("game_id").cast(pl.Int64),
        home_win=(pl.col("home_score").cast(pl.Int64) > pl.col("away_score").cast(pl.Int64)).cast(pl.Int8),
    )
    prior = asof_priors(loaded, season)
    constant = win_prob_from_margin(get_constants("pwhl").hfa, league="pwhl")
    out = plays.join(winner, on="game_id", maintain_order="left").join(
        prior, on="game_id", how="left", maintain_order="left"
    )
    assert out.height == plays.height
    print(
        f"  {season}: {out['game_id'].n_unique()} games, {prior.height} rated, home won {winner['home_win'].mean():.3f}"
    )
    return out.filter(pl.col("event") != "goal").with_columns(
        has_asof=pl.col("pregame_asof").is_not_null(),
        pregame_const=pl.lit(constant),
        pregame=pl.col("pregame_asof").fill_null(constant),
    )


def features(plays: pl.DataFrame, prior: str = "pregame") -> pl.DataFrame:
    p = plays[prior]
    return in_game_features(plays, 0.5).with_columns((p / (1 - p)).log().alias("pregame_logit"))


# ---- candidates ----


def ridge_to(X: np.ndarray, y: np.ndarray, center: np.ndarray, k: float) -> np.ndarray:
    """Logistic coefficients (intercept last) with a penalty on their distance from ``center``.

    The penalty is that of ``k`` plays of average information: ``k * v_j * (b_j - c_j)^2 / 8`` for a column with
    variance ``v_j`` (1 for the intercept).
    """
    A = np.column_stack([X, np.ones(len(X))])
    weight = k * np.append(X.var(axis=0), 1.0) / 4
    scale: np.ndarray = np.append(X.std(axis=0), 1.0)

    def loss(u: np.ndarray) -> tuple[float, np.ndarray]:
        b = u / scale
        z = A @ b
        value = np.sum(np.logaddexp(0, z) - y * z) + 0.5 * np.sum(weight * (b - center) ** 2)
        return value, (A.T @ (sigmoid(z) - y) + weight * (b - center)) / scale

    done = minimize(loss, center * scale, jac=True, method="L-BFGS-B", options={"maxiter": 2000, "ftol": 1e-12})
    assert done.success, done.message
    coefficients: np.ndarray = done.x / scale
    return coefficients


def fit_all(plays: pl.DataFrame, nhl: dict, only: str | None = None) -> dict[str, dict]:
    """Every candidate and ``score_time`` fit on ``plays``, as model files (``features``, ``coef``, ``intercept``)."""
    feats, y = features(plays), plays["home_win"].to_numpy().astype(float)
    X = _wp_design(feats, nhl)
    center: np.ndarray = np.append(nhl["coef"], nhl["intercept"])
    base = {"features": nhl["features"], "time_floor_sec": nhl["time_floor_sec"]}
    out = {}
    for name in [only] if only else ["score_time", *ORDER]:
        if name == "score_time":
            spec = {"features": SCORE_TIME, "time_floor_sec": nhl["time_floor_sec"]}
            coef, b0 = fit(_wp_design(feats, spec), y)
            out[name] = {**spec, "coef": coef.tolist(), "intercept": b0}
            continue
        if name == "nhl":
            b = center
        elif name == "nhl_recalibrated":
            z = X @ center[:-1] + center[-1]
            slope, a = fit(z[:, None], y)
            b = np.append(slope[0] * center[:-1], a + slope[0] * center[-1])
        elif name == "refit":
            coef, b0 = fit(X, y)
            b = np.append(coef, b0)
        else:
            b = ridge_to(X, y, center, float(name.split("_")[1]))
        out[name] = {**base, "coef": b[:-1].tolist(), "intercept": float(b[-1])}
    return out


def predict(plays: pl.DataFrame, model: dict, prior: str = "pregame") -> np.ndarray:
    feats = features(plays, prior)
    logits = _wp_design(feats, model) @ np.asarray(model["coef"]) + model["intercept"]
    probabilities: np.ndarray = _settle_decided(feats, sigmoid(logits))
    return probabilities


def row_ll(y: np.ndarray, p: np.ndarray) -> np.ndarray:
    p = np.clip(p, 1e-15, 1 - 1e-15)
    losses: np.ndarray = -(y * np.log(p) + (1 - y) * np.log(1 - p))
    return losses


def cross_validate(plays: pl.DataFrame, nhl: dict) -> list[dict]:
    """Each model's out-of-fold log loss, and its per-game difference from the best with a standard error."""
    y, gid = plays["home_win"].to_numpy().astype(float), plays["game_id"].to_numpy()
    games, inv = np.unique(gid, return_inverse=True)
    rng = np.random.default_rng(SEED)
    loss = {n: np.zeros(len(y)) for n in ["pregame", "score_time", *ORDER]}
    loss["pregame"] = row_ll(y, plays["pregame"].to_numpy())
    for _ in range(REPEATS):
        fold = rng.permutation(len(games)) % FOLDS
        for k in range(FOLDS):
            test = fold[inv] == k
            held = plays.filter(pl.Series(test))
            for name, model in fit_all(plays.filter(pl.Series(~test)), nhl).items():
                loss[name][test] += row_ll(y[test], predict(held, model)) / REPEATS
    best = min(ORDER, key=lambda n: loss[n].mean())
    out = []
    for name, value in loss.items():
        per_game = np.bincount(inv, weights=value - loss[best]) * len(games) / len(y)
        out.append(
            {
                "model": name,
                "candidate": name in ORDER,
                "log_loss": float(value.mean()),
                "minus_best": float(per_game.mean()),
                "se": float(per_game.std(ddof=1) / np.sqrt(len(games))),
            }
        )
    return out


def choose(rows: list[dict]) -> str:
    """The simplest candidate within one standard error of the best."""
    for row in rows:
        if row["candidate"] and row["minus_best"] <= row["se"]:
            name = row["model"]
            if not isinstance(name, str) or not name.strip():
                raise ValueError("Expected a named PWHL candidate")
            return name
    raise ValueError("No PWHL candidate within one standard error")


# ---- holdout ----


def boot(plays: pl.DataFrame, y: np.ndarray, p: np.ndarray, others: dict[str, np.ndarray]) -> dict:
    """95% intervals over whole games: the log loss and Brier differences from ``others`` and the calibration line."""
    _, inv = np.unique(plays["game_id"].to_numpy(), return_inverse=True)
    n = inv.max() + 1
    order = np.argsort(inv, kind="stable")
    rows = np.split(order, np.cumsum(np.bincount(inv))[:-1])
    size = np.bincount(inv)
    rng = np.random.default_rng(SEED)
    draws = [rng.integers(0, n, n) for _ in range(BOOT)]
    out: dict = {}
    for name, q in others.items():
        out[name] = {}
        for metric, d in (("log_loss", row_ll(y, p) - row_ll(y, q)), ("brier", (p - y) ** 2 - (q - y) ** 2)):
            total = np.bincount(inv, weights=d)
            means = [total[i].sum() / size[i].sum() for i in draws]
            out[name][metric] = {"diff": float(d.mean()), "ci95": np.percentile(means, [2.5, 97.5]).tolist()}
    lines = [calibration_line(y[r], p[r]) for i in draws for r in [np.concatenate([rows[g] for g in i])]]
    out["calibration"] = {
        "intercept_ci95": np.percentile([a for a, _ in lines], [2.5, 97.5]).tolist(),
        "slope_ci95": np.percentile([b for _, b in lines], [2.5, 97.5]).tolist(),
    }
    return out


def score_holdout(plays: pl.DataFrame, models: dict[str, dict], name: str, prior: str) -> dict:
    """The holdout record of one model, against the baselines and the NHL coefficients."""
    y = plays["home_win"].to_numpy().astype(float)
    p = {n: predict(plays, m, prior) for n, m in models.items()} | {"pregame": plays[prior].to_numpy()}
    slices = phase(features(plays, prior), plays)
    found = {n: scores(y, q) for n, q in p.items()}
    found[name]["by_phase"] = {
        str(k): {n: scores(y[slices == k], p[n][slices == k]) for n in (name, "score_time")} for k in np.unique(slices)
    }
    found[name]["reliability"] = reliability(y, p[name])
    others = {n: q for n, q in p.items() if n != name}
    return {"games": plays["game_id"].n_unique(), "scores": found, "minus": boot(plays, y, p[name], others)}


def passes(record: dict, name: str) -> dict[str, bool]:
    """The three tests of the rule."""
    low, high = record["minus"]["calibration"]["slope_ci95"]
    return {
        "beats_pregame": record["minus"]["pregame"]["log_loss"]["ci95"][1] < 0,
        "no_worse_than_score_time": record["minus"]["score_time"]["log_loss"]["diff"] <= 0,
        "slope_holds_one": low <= 1 <= high,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=None, help="local <pbp|schedules|game_info>_<season>.parquet files")
    ap.add_argument("--holdout", action="store_true", help="score the holdout and write the model")
    args = ap.parse_args()
    nhl = json.loads(NHL_PATH.read_text(encoding="utf-8"))
    loaded = load(args.data_dir)
    seasons = DEV + (HOLDOUT if args.holdout else [])
    print("Seasons...")
    plays = pl.concat([season_plays(loaded, s) for s in seasons]).filter(~finished())
    dev = plays.filter(pl.col("season").is_in(DEV))
    print(f"Development: {dev.height:,} plays, {dev['game_id'].n_unique()} games")
    rows = cross_validate(dev, nhl)
    for r in rows:
        print(f"  {r['model']:17s} {r['log_loss']:.5f}  {r['minus_best']:+.5f} ({r['se']:.5f})")
    chosen = choose(rows)
    print(f"Chosen: {chosen}")
    if args.holdout:
        write(plays, dev, rows, chosen, nhl)


def write(plays: pl.DataFrame, dev: pl.DataFrame, rows: list[dict], chosen: str, nhl: dict) -> None:
    """Score the holdout under the rule and write the model that passed, its record and the test fixtures."""
    held = plays.filter(pl.col("season").is_in(HOLDOUT))
    print(f"Holdout: {held.height:,} plays, {held['game_id'].n_unique()} games")
    models = fit_all(dev, nhl)
    tried, shipped = {}, None
    for name in dict.fromkeys([chosen, "nhl"]):
        record = score_holdout(held, models, name, "pregame")
        tried[name] = {**record, "tests": passes(record, name)}
        if name != "nhl":
            tried[name]["tests"]["no_worse_than_nhl"] = record["minus"]["nhl"]["log_loss"]["diff"] <= 0
        print(f"  {name}: {tried[name]['tests']}")
        if all(tried[name]["tests"].values()):
            shipped = name
            break
    for n, r in tried[name]["scores"].items():
        print(f"  {n:17s} log loss {r['log_loss']:.5f}  Brier {r['brier']:.5f}  slope {r['calibration_slope']:.3f}")
    print(f"  minus: {json.dumps(tried[name]['minus'])}")
    print(f"Ships: {shipped}")
    report = {
        "development": {"seasons": DEV, "games": dev["game_id"].n_unique(), "plays": dev.height, "cross_validation": rows},
        "chosen": chosen,
        "holdout": {"seasons": HOLDOUT, "last_game_id": held["game_id"].max(), "plays": held.height, **tried},
        "shipped": shipped,
    }  # fmt: skip
    if shipped:
        report["holdout_constant_prior"] = score_holdout(held, models, shipped, "pregame_const")
        meta = {k: nhl[k] for k in ("trained_seasons", "trained_date", "n_plays", "n_games")}
        if shipped != "nhl":
            meta = {"trained_seasons": DEV, "n_plays": dev.height, "n_games": dev["game_id"].n_unique()}
        model = {
            "league": "pwhl",
            "coefficients": "NHL model's, unchanged" if shipped == "nhl" else shipped,
            **models[shipped],
            **meta,
            "holdout_seasons": HOLDOUT,
        }
        MODEL_PATH.write_text(json.dumps(model, indent=2) + "\n", encoding="utf-8", newline="\n")
        cols = [c for c in held.columns if c not in ("event", "has_asof", "pregame_asof", "pregame_const")]
        held.select(cols).write_parquet(FIXTURES / "in_game_wp_holdout_plays.parquet", compression_level=19)
    report = json.loads(json.dumps(report), parse_float=lambda v: round(float(v), 6))
    REPORT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
