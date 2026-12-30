"""Design comparison behind the NBA in-game win-probability formula (2026-12-28).

The booster of #1075 answered 0.04% to 99.7% by the pregame number alone once a game started under about 17% or
over about 91%, whatever the score (``train_in_game_wp.py`` says why). The rule, written before any candidate
was scored:

* **Choosing.** Forward folds: test 2022, 2023 and 2025, each trained on earlier seasons only, 2024 left out. The
  score is play log loss averaged inside a game, then over games. Take the simplest candidate within one standard
  error of the best among those that pass the shape checks on every fold: a tie at the tip is within 6 points of
  the start for any start from 3% to 97%; a 10% underdog up 25 with five minutes left is at 95% or more (and the
  mirror); never lower for a better start or score.
* **Adopting**, once, on 2026 against the shipped booster: (1) the mean paired difference plus two standard errors
  is at most +0.002; (2) the repository's own gates pass. 2027 to date is a second look that can only stop it.

**Result.** ``formula`` won the folds. **Check 1 missed its limit on 2026**: -0.0052, standard error 0.0045, so
+0.0037 at two standard errors. 2024, which neither model was fit on, was scored after that miss, so it is extra evidence and not a
pass: -0.0110, standard error 0.0047.
**Check 2 missed too.** ``test_in_game_wp_calibration_gate_2024`` read 399 games of 2024 and allows a gap of 0.05;
the formula's largest was 0.056 (the booster's 0.030, a pass). 399 games are too few for that limit. Draws of 399
games, with the real gaps taken out, still go over 0.05 most of the time; draws of 1,320 seldom do. On the whole
season the formula's largest gap is 0.036 and the booster's 0.059, looked at after the miss. The old sample started
games from as-of team ratings, the season check starts them from the line. ``calibration`` in the json holds these
numbers.

**Calibration is a tie overall.** The booster has the smaller gap on 2026 and on 2027 to date, the formula on 2024, and
over the three together they are level. The case for the formula is the extreme starts and the log loss.

The owner took the formula on 2026-12-28 knowing both misses, and moved the calibration check to the whole
season with the same 0.05 limit.

Run (any IP; the pbp releases; about 12 minutes without the cache)::

    uv run python tools/models/nba_prediction/in_game_wp_design.py --cache .cache/wp_design
"""

from __future__ import annotations

import argparse
import importlib.util
import io
import json
import subprocess
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("train_in_game_wp", HERE / "train_in_game_wp.py")
assert _spec is not None and _spec.loader is not None
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)

FOLDS = {2022: range(2013, 2022), 2023: range(2013, 2023), 2025: range(2013, 2024)}
SCORED = (2026, 2027, 2024)  # in the order they were looked at
PRIORS = (0.03, 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.85, 0.9, 0.95, 0.97)
SECS = fit.REGULATION_SECONDS["00"]
LEAF_GAMES = {"min_child_weight": 2.0, "reg_lambda": 1.0}  # hessian 0.25 a game at most: 8 games a leaf or more


def frame(season: int, cache: Path) -> pl.DataFrame:
    path = cache / f"nba_{season}.parquet"
    if not path.exists():
        cache.mkdir(parents=True, exist_ok=True)
        fit.season_frame("00", season).write_parquet(path)
    return pl.read_parquet(path)


def game_log_loss(plays: pl.DataFrame, p: np.ndarray) -> np.ndarray:
    """Play log loss averaged inside each game (sorted by season and game id)."""
    if p.shape != (plays.height,):
        raise ValueError("expected one win probability per play")
    y, q = plays["home_win"].to_numpy(), np.clip(p, 1e-6, 1 - 1e-6)
    loss = -(y * np.log(q) + (1 - y) * np.log(1 - q))
    rows = plays.select("season", "game_id").with_columns(pl.Series("loss", loss))
    games = rows.group_by("season", "game_id").agg(pl.col("loss").mean()).sort("season", "game_id")
    means: np.ndarray = games["loss"].to_numpy()
    return means


def _states(rows: list[tuple[float, float, float]]) -> pl.DataFrame:
    """Model inputs for ``(start, home lead, seconds left)`` rows, away possession."""
    start, lead, sec = (np.array(v, dtype=float) for v in zip(*rows))
    return pl.DataFrame(
        {
            "score_diff": lead,
            "sec_left": sec,
            "sqrt_sec_left_60": np.sqrt(np.maximum(sec, 60.0)),
            "pregame_logit": np.log(start / (1 - start)),
            "home_has_ball": np.zeros(len(rows)),
            "margin_per_sqrt_sec": lead / np.sqrt(sec + 1.0),
        }
    )


def predict(model: Any, plays: pl.DataFrame) -> np.ndarray:
    """Score each play in the fitted feature order, before column labels are lost."""
    names = model.feature_names
    if names is None:
        raise ValueError("win probability model has no feature names")
    selected = plays.select(names)
    if selected.columns != list(names):
        raise ValueError("expected individual win probability features in model order")
    probabilities: np.ndarray = model.inplace_predict(selected.to_numpy())
    if probabilities.shape != (plays.height,):
        raise ValueError("expected one win probability per play")
    return probabilities


def shape(model: Any) -> dict[str, float]:
    opening = predict(model, _states([(p, 0, SECS) for p in PRIORS]))
    late = predict(model, _states([(0.1, 25, 300), (0.9, -25, 300)]))
    return {
        "largest_opening_gap": round(float(np.abs(opening - np.array(PRIORS)).max()), 4),
        "underdog_up_25_5_min": round(float(late[0]), 4),
        "favorite_down_25_5_min": round(float(late[1]), 4),
    }


def _booster(plays: pl.DataFrame, last: int, *, by_game: bool) -> Any:
    params = fit._XGB_PARAMS | (LEAF_GAMES if by_game else {})

    def mat(d: pl.DataFrame) -> xgb.DMatrix:
        w = 1.0 / d.select(pl.len().over("season", "game_id")).to_series().to_numpy() if by_game else None
        x = d.select(fit._IN_GAME_FEATURES).to_numpy()
        return xgb.DMatrix(x, label=d["home_win"].to_numpy(), weight=w, feature_names=fit._IN_GAME_FEATURES)

    val = [(mat(plays.filter(pl.col("season") == last)), "val")]
    stop = xgb.train(
        params,
        mat(plays.filter(pl.col("season") < last)),
        fit._MAX_ROUNDS,
        evals=val,
        early_stopping_rounds=30,
        verbose_eval=False,
    )
    return xgb.train(params, mat(plays), num_boost_round=int(stop.best_iteration) + 1)


def candidates(plays: pl.DataFrame, last: int) -> dict[str, Any]:
    return {
        "formula": fit._ClockFormula(SECS, fit.fit_formula(plays, SECS), {}),
        "booster_three_seasons": _booster(plays.filter(pl.col("season") > last - 3), last, by_game=False),
        "booster_all_seasons": _booster(plays, last, by_game=False),
        "booster_all_seasons_by_game": _booster(plays, last, by_game=True),
    }


def paired(new: np.ndarray, old: np.ndarray) -> dict[str, float]:
    d = new - old
    se = float(d.std(ddof=1) / np.sqrt(len(d)))
    return {
        "games": len(d),
        "new": round(float(new.mean()), 5),
        "old": round(float(old.mean()), 5),
        "difference": round(float(d.mean()), 5),
        "se": round(se, 5),
        "difference_plus_2se": round(float(d.mean()) + 2 * se, 5),
    }


def largest_gap(model: Any, plays: pl.DataFrame) -> float:
    """The largest gap, over tenths of the predicted chance, between the mean prediction and the home win rate."""
    p, y = predict(model, plays), plays["home_win"].to_numpy()
    tenth = np.minimum((p * 10).astype(int), 9)
    return round(max(abs(float((p - y)[tenth == t].mean())) for t in range(10)), 4)


def noise_share(model: Any, plays: pl.DataFrame, games: int, *, draws: int = 2000) -> float:
    """Share of draws of ``games`` games whose largest gap tops 0.05 with the season's own gaps taken out.

    What is left is chance alone, so it is how often the check would fail a model with no gap at all.
    """
    p, y = predict(model, plays), plays["home_win"].to_numpy()
    tenth = np.minimum((p * 10).astype(int), 9)
    game = plays["game_id"].rank("dense").to_numpy().astype(int) - 1
    n = int(game.max()) + 1
    rows = np.stack([np.bincount(game, tenth == t, n) for t in range(10)], axis=1)
    off = np.stack([np.bincount(game, (p - y) * (tenth == t), n) for t in range(10)], axis=1)
    weight = np.random.default_rng(0).multinomial(games, np.full(n, 1 / n), draws)
    gaps = (weight @ off) / (weight @ rows) - off.sum(0) / rows.sum(0)
    return round(float((np.abs(gaps).max(1) > 0.05).mean()), 3)


def old_sample_gap(model: Any) -> float:
    """Largest gap on the 399-game sample the check read until 2026-12-28 (read from git history, so not in a shallow clone)."""
    ref = f"{fit.LEAGUES['00']['baseline'][0]}:tests/fixtures/nba_prediction/pbp_sample_2024.parquet"
    raw = subprocess.run(["git", "-C", str(HERE), "show", ref], capture_output=True, check=True).stdout
    games = pl.read_parquet(io.BytesIO(raw)).partition_by("game_id", maintain_order=True)
    rows = [
        fit.in_game_features(g, float(g["pregame_home_prob"][0])).with_columns(g["home_win"].cast(pl.Float64))
        for g in games
    ]
    return largest_gap(model, pl.concat(rows))


def calibration(formula: Any, booster: Any, cache: Path) -> dict[str, Any]:
    """The largest gaps on each unseen season, on the check's old sample, and how much of a gap chance alone makes."""
    seasons = {s: frame(s, cache) for s in sorted(SCORED)}
    plays = seasons[2024]
    models = {"formula": formula, "booster": booster}
    every_30th = plays.filter(pl.int_range(pl.len()).over("game_id") % 30 == 0)
    return {
        "limit": 0.05,
        "largest_gap": {
            str(s): {n: largest_gap(m, d) for n, m in models.items()} | {"games": d["game_id"].n_unique()}
            for s, d in seasons.items()
        },
        "largest_gap_pooled": {n: largest_gap(m, pl.concat(seasons.values())) for n, m in models.items()},
        "old_sample_399_games": {n: old_sample_gap(m) for n, m in models.items()},
        "share_over_the_limit_by_chance": {
            "399_games_every_30th_play": noise_share(formula, every_30th, 399),
            "399_games_every_play": noise_share(formula, plays, 399),
            "1320_games_every_play": noise_share(formula, plays, 1320),
            "478_games_every_play": noise_share(formula, plays, 478),
        },
    }


def write_calibration_fixture() -> Path:
    """Every play of every 2024 game, with the line's start and the result: the season calibration check's fixture."""
    pbp = fit._load_pbp("00", 2024)
    finals = pbp.group_by("game_id", maintain_order=True).agg(pl.col("home_score", "away_score").last())
    finals = finals.filter(pl.col("home_score") != pl.col("away_score")).select(
        "game_id", (pl.col("home_score") > pl.col("away_score")).alias("home_win")
    )
    starts = fit._priors("00", 2024, pbp)
    plays = fit.ot_adjusted_seconds(pbp, regulation_periods=4).join(finals, on="game_id", maintain_order="left")
    path = HERE.parents[2] / "tests" / "fixtures" / "nba_prediction" / "nba_calibration_2024.parquet"
    plays.select(
        "game_id",
        pl.col("start_game_seconds_remaining", "home_score", "away_score", "team_id", "home_team_id").cast(pl.Int32),
        pl.col("game_id").replace_strict(starts, return_dtype=pl.Float64).alias("pregame_home_prob"),
        "home_win",
    ).write_parquet(path, compression="zstd", compression_level=19)
    return path


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--cache", type=Path, default=Path(".cache/wp_design"))
    ap.add_argument("--calibration-fixture", action="store_true", help="write the 2024 calibration fixture and stop")
    ap.add_argument("--calibration-only", action="store_true", help="rewrite calibration in the json and stop")
    args = ap.parse_args()
    if args.calibration_fixture:
        print(write_calibration_fixture())
        return
    cache = args.cache
    shipped = fit._baseline(*fit.LEAGUES["00"]["baseline"])
    formula = fit.load_model(fit.MODELS_DIR / fit.LEAGUES["00"]["artifact"])
    out = HERE / "in_game_wp_nba_design.json"
    if args.calibration_only:
        report = json.loads(out.read_text(encoding="utf-8"))
        report["calibration"] = calibration(formula, shipped, cache)
        out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report["calibration"], indent=2))
        return
    losses: dict[str, list[np.ndarray]] = {}
    shapes: dict[str, dict[str, Any]] = {}
    for test, seasons in FOLDS.items():
        # a sixth of the plays: neighbors in a game carry nearly the same information
        plays = pl.concat([frame(s, cache).sample(fraction=1 / 6, seed=0) for s in seasons])
        held = frame(test, cache)
        for name, model in candidates(plays, max(seasons)).items():
            losses.setdefault(name, []).append(game_log_loss(held, predict(model, held)))
            shapes.setdefault(name, {})[str(test)] = shape(model)
    pooled = {n: np.concatenate(v) for n, v in losses.items()}
    scored = {}
    for season in SCORED:
        held = frame(season, cache)
        new, old = (game_log_loss(held, predict(m, held)) for m in (formula, shipped))
        scored[str(season)] = paired(new, old)
    report = {
        "rule": "see the docstring of in_game_wp_design.py; written before any candidate was scored",
        "folds": {
            n: paired(x, pooled["booster_three_seasons"]) | {"shape": shapes[n]}
            for n, x in sorted(pooled.items(), key=lambda kv: float(kv[1].mean()))
        },
        "against_the_shipped_booster": scored,
        "shipped_booster_shape": shape(shipped),
        "formula_shape": shape(formula),
        "calibration": calibration(formula, shipped, cache),
        "check_1_limit": 0.002,
        "check_1_passed": scored["2026"]["difference_plus_2se"] <= 0.002,
    }
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
