"""One expected goals model for the NHL and the PWHL, or one each? The rule is in ``PLAN.md``.

No shipped model is read, refitted or changed.

Usage::

    uv run python tools/models/one_hockey_xg/study.py --cache <dir> [--threads N]

``<dir>`` holds ``nhl/{season}.parquet`` and ``pwhl/{season}.parquet``; a missing file is downloaded there.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import urllib.request
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

from sportsdataverse.pwhl._impact_contract import adapt_pwhl_pbp

HERE = Path(__file__).resolve().parent
RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
ASSETS = {"nhl": "nhl_pbp_full/play_by_play_{}.parquet", "pwhl": "pwhl_pbp/play_by_play_{}.parquet"}
SEASONS = (2024, 2025, 2026, 2027)
SHOTS = ["SHOT", "GOAL"]
EVENTS = [*SHOTS, "BLOCKED_SHOT", "FACEOFF"]
COLUMNS = ["game_id", "event_idx", "event_type", "secondary_type", "period", "period_type", "game_seconds"]
COLUMNS += ["event_team_abbr", "home_abbr", "x_fixed", "y_fixed", "home_skaters", "away_skaters", "empty_net"]
NET = 89.0
INPUTS = ["distance", "angle", "x", "y", "skaters", "opponents", "overtime", "last_seconds", "last_x", "last_y"]
INPUTS += ["last_same_team", "last_was_shot", "last_was_block", "last_was_faceoff"]
SETTINGS = {
    "objective": "binary:logistic",
    "eval_metric": "logloss",
    "max_depth": 4,
    "eta": 0.05,
    "min_child_weight": 20,
    "tree_method": "hist",
}
RESAMPLES = 2_000
NHL_ALLOWANCE = 0.0002
SEED = 20261226


def load(league: str, season: int, cache: Path) -> tuple[pl.DataFrame, str]:
    """One season's released plays on the shared columns, and the sha256 of the file."""
    path = cache / league / f"{season}.parquet"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(f"{RELEASES}/{ASSETS[league].format(season)}", timeout=300) as answer:
            path.write_bytes(answer.read())
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if league == "pwhl":
        return adapt_pwhl_pbp(pl.read_parquet(path)).select(COLUMNS), digest
    return pl.read_parquet(path, columns=COLUMNS), digest


def right_way_round(plays: pl.DataFrame) -> pl.DataFrame:
    """Turn a period around when most of its shots, both teams', are recorded in the shooter's own half."""
    side = pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1).otherwise(-1)
    shot = pl.col("event_type").is_in(SHOTS)
    typical = (pl.col("x_fixed") * side).filter(shot).median().over("game_id", "period")
    turned = pl.when(typical < 0).then(-1.0).otherwise(1.0)
    return plays.with_columns(pl.col("x_fixed", "y_fixed") * turned)


def shots(plays: pl.DataFrame) -> pl.DataFrame:
    """Shots on goal with a goalie in net, each with the play before it, seen from the shooting team's side."""
    home = pl.col("event_team_abbr") == pl.col("home_abbr")
    side = pl.when(home).then(1.0).otherwise(-1.0)
    penalty_shot = pl.col("secondary_type").fill_null("").str.contains("(?i)penalty.shot") | (
        pl.min_horizontal("home_skaters", "away_skaters") < 1
    )
    d = (
        right_way_round(plays.filter(pl.col("event_type").is_in(EVENTS) & (pl.col("period_type") != "SHOOTOUT")))
        .sort("game_id", "event_idx")
        .with_columns(home=home)
    )

    def last(name: str) -> pl.Expr:
        return pl.col(name).shift(1).over("game_id")

    d = d.with_columns(
        last_seconds=(pl.col("game_seconds") - last("game_seconds")).cast(pl.Float64),
        last_x=last("x_fixed") * side,
        last_y=last("y_fixed") * side,
        last_same_team=(last("home") == pl.col("home")).cast(pl.Float64),
        last_was_shot=last("event_type").is_in(SHOTS).cast(pl.Float64),
        last_was_block=(last("event_type") == "BLOCKED_SHOT").cast(pl.Float64),
        last_was_faceoff=(last("event_type") == "FACEOFF").cast(pl.Float64),
        x=pl.col("x_fixed") * side,
        y=pl.col("y_fixed") * side,
        skaters=pl.when(home).then("home_skaters").otherwise("away_skaters").cast(pl.Float64),
        opponents=pl.when(home).then("away_skaters").otherwise("home_skaters").cast(pl.Float64),
        overtime=(pl.col("period_type") == "OVERTIME").cast(pl.Float64),
        goal=(pl.col("event_type") == "GOAL").cast(pl.Int8),
    )
    keep = (
        pl.col("event_type").is_in(SHOTS)
        & (penalty_shot == False)
        & (pl.col("empty_net").fill_null(False) == False)
        & pl.col("x").is_not_null()
        & pl.col("y").is_not_null()
    )
    return (
        d.filter(keep)
        .with_columns(
            distance=((NET - pl.col("x")) ** 2 + pl.col("y") ** 2).sqrt(),
            angle=pl.arctan2(pl.col("y").abs(), NET - pl.col("x")).degrees(),
        )
        .select("game_id", "goal", *INPUTS)
    )


def matrix(d: pl.DataFrame, marked: bool, margin: np.ndarray | None = None) -> xgb.DMatrix:
    """The model's inputs, with the PWHL mark when ``marked`` and a starting log-odds when given."""
    names = [*INPUTS, "pwhl"] if marked else INPUTS
    x = d.select(pl.col(names).cast(pl.Float32)).to_numpy()
    return xgb.DMatrix(x, label=d["goal"].to_numpy(), feature_names=names, base_margin=margin)


def fit(d: pl.DataFrame, threads: int, marked: bool = False, margin: np.ndarray | None = None) -> xgb.Booster:
    """Choose the number of trees with five folds by game, then fit on everything given."""
    settings = {**SETTINGS, "nthread": threads, "seed": SEED}
    games = d.select(pl.struct("pwhl", "game_id").rank("dense") - 1).to_series().to_numpy()
    fold = np.random.default_rng(SEED).permutation(np.arange(games.max() + 1) % 5)[games]
    folds = [(np.flatnonzero(fold != k), np.flatnonzero(fold == k)) for k in range(5)]
    data = matrix(d, marked, margin)
    scores = xgb.cv(settings, data, 2_000, folds=folds, early_stopping_rounds=40, as_pandas=False)
    return xgb.train(settings, data, len(scores["test-logloss-mean"]))


def score_season(d: pl.DataFrame, season: int, threads: int) -> pl.DataFrame:
    """Every model's chance for the shots of ``season``, fitted on the other seasons of both leagues."""
    train, test = d.filter(pl.col("season") != season), d.filter(pl.col("season") == season)
    women, men = train.filter(pl.col("pwhl") == 1), train.filter(pl.col("pwhl") == 0)
    nhl, pwhl = fit(men, threads), fit(women, threads)
    both, unmarked = fit(train, threads, marked=True), fit(train, threads)
    corrected = fit(women, threads, margin=nhl.predict(matrix(women, False), output_margin=True))
    plain = matrix(test, False)
    start = nhl.predict(plain, output_margin=True)
    is_women = (test["pwhl"] == 1).to_numpy()
    from_nhl = nhl.predict(plain)
    rounds = {"nhl": nhl, "pwhl": pwhl, "both": both, "unmarked": unmarked, "corrected": corrected}
    print(season, {k: b.num_boosted_rounds() for k, b in rounds.items()}, flush=True)
    return test.select("season", "pwhl", "game_id", "goal").with_columns(
        pl.Series("own", np.where(is_women, pwhl.predict(plain), from_nhl)),
        pl.Series("both", both.predict(matrix(test, True))),
        pl.Series("both, no mark", unmarked.predict(plain)),
        pl.Series("nhl as it is", from_nhl),
        pl.Series("nhl, corrected", corrected.predict(matrix(test, False, start))),
    )


def area_under_curve(goal: np.ndarray, chance: np.ndarray) -> float:
    """The chance that a goal is rated above a save."""
    rank = pl.Series(chance).rank().to_numpy()
    goals = float(goal.sum())
    return float((rank[goal == 1].sum() - goals * (goals + 1) / 2) / (goals * (len(goal) - goals)))


def compare(scored: pl.DataFrame, models: list[str]) -> dict[str, Any]:
    """Log loss of each model, and its change against the league's own model, over resampled games."""
    p = pl.col(models).cast(pl.Float64)
    loss = scored.select("season", "game_id", *[-pl.when(pl.col("goal") == 1).then(p).otherwise(1 - p).log()])
    games = loss.group_by("season", "game_id").agg(pl.col(models).sum(), pl.len().alias("n")).sort("season", "game_id")
    total, n = games.select(models).to_numpy(), games["n"].to_numpy()
    rng = np.random.default_rng(SEED)
    weight = rng.multinomial(len(n), np.full(len(n), 1 / len(n)), RESAMPLES)
    drawn = weight @ total / (weight @ n)[:, None]
    point = total.sum(axis=0) / n.sum()
    goal = scored["goal"].to_numpy()
    out: dict[str, Any] = {"shots": int(n.sum()), "games": len(n), "goals": int(goal.sum()), "models": {}}
    for i, m in enumerate(models):
        change = drawn[:, i] - drawn[:, 0]
        chance = scored[m].to_numpy()
        out["models"][m] = {
            "log_loss": float(point[i]),
            "change_from_own": float(point[i] - point[0]),
            "range": [float(q) for q in np.quantile(change, [0.025, 0.975])],
            "goals_over_expected": float(goal.sum() / chance.sum()),
            "auc": area_under_curve(goal, chance),
        }
    return out


def judge(pwhl: dict[str, Any], nhl: dict[str, Any]) -> dict[str, bool]:
    """The two conditions of the rule in ``PLAN.md``."""
    checks = {
        "better_in_the_pwhl": pwhl["models"]["both"]["range"][1] < 0,
        "no_worse_in_the_nhl": nhl["models"]["both"]["range"][1] <= NHL_ALLOWANCE,
    }
    return {**checks, "pass": all(checks.values())}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cache", type=Path, required=True, help="directory for the released files")
    parser.add_argument("--threads", type=int, default=2)
    args = parser.parse_args()
    files, parts = {}, []
    for league in ASSETS:
        for season in SEASONS:
            plays, digest = load(league, season, args.cache)
            files[ASSETS[league].format(season)] = digest
            parts.append(shots(plays).with_columns(season=pl.lit(season), pwhl=pl.lit(int(league == "pwhl"))))
    d = pl.concat(parts)
    scored = pl.concat([score_season(d, s, args.threads) for s in SEASONS])
    result: dict[str, Any] = {"files": files}
    for league, models in {
        "pwhl": ["own", "both", "both, no mark", "nhl as it is", "nhl, corrected"],
        "nhl": ["own", "both", "both, no mark"],
    }.items():
        mine = scored.filter(pl.col("pwhl") == int(league == "pwhl"))
        result[league] = compare(mine, models)
        result[league]["by_season"] = {str(s): compare(mine.filter(pl.col("season") == s), models) for s in SEASONS}
    result["verdict"] = judge(result["pwhl"], result["nhl"])
    (HERE / "result.json").write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(result["verdict"]))


if __name__ == "__main__":
    main()
