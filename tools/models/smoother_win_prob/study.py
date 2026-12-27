"""Would a smoother football win probability miss less in runs, and score as well? The rule is in ``PLAN.md``.

Fits study models only. The shipped models are not read, refitted or changed.

Usage::

    uv run python tools/models/smoother_win_prob/study.py --league nfl --cache <dir>
    uv run python tools/models/smoother_win_prob/study.py --league cfb --cache <dir>
    uv run python tools/models/smoother_win_prob/study.py --league cfb --cache <dir> --without-tries
"""

from __future__ import annotations

import argparse
import hashlib
import json
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

HERE = Path(__file__).resolve().parent
RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
FIT = tuple(range(2016, 2023))
CHOOSE = (2023, 2024, 2025)
TEST = (2013, 2014, 2015, 2026)
CARRY = (0.9, 0.8, 0.7, 0.6)
BAGS = 8
STIFF_WEIGHT = 200
CHOICE_SLACK = 0.0005
MAX_WORSE = 0.001
DRAWS = 1000
SEED = 20261226

NFL_FEATURES = [
    "receive_2h_ko",
    "spread_time",
    "home",
    "half_seconds_remaining",
    "game_seconds_remaining",
    "Diff_Time_Ratio",
    "score_differential",
    "down",
    "ydstogo",
    "yardline_100",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
]
CFB_FEATURES = [
    "start.pos_team_receives_2H_kickoff",
    "start.spread_time",
    "start.TimeSecsRem",
    "start.adj_TimeSecsRem",
    "start.ExpScoreDiff_Time_Ratio",
    "pos_score_diff_start",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.is_home",
    "start.posTeamTimeouts",
    "start.defPosTeamTimeouts",
    "period",
]
#: The settings of the model without the point spread, the same in both leagues (cards of ``wp_naive.ubj``).
NAIVE = (
    {"eta": 0.2, "gamma": 0.0, "subsample": 0.8, "colsample_bytree": 0.8, "max_depth": 4, "min_child_weight": 1},
    65,
)


@dataclass(frozen=True)
class League:
    """Where a league's plays are, which inputs its models take, and today's settings and number of trees."""

    asset: str
    features: list[str]
    spread_feature: str
    spread: tuple[dict[str, Any], int]
    read: Callable[[pl.DataFrame], pl.DataFrame]


def nfl_plays(raw: pl.DataFrame) -> pl.DataFrame:
    """The NFL's plays in order, with the shared columns the study scores on."""
    at_home = pl.col("posteam") == pl.col("home_team")
    return (
        raw.filter(pl.col("play_type").is_not_null() & (pl.col("qtr") <= 4) & pl.col("posteam").is_not_null())
        .sort("game_id", "order_sequence")
        .with_columns(
            home=at_home.cast(pl.Float64),
            game=pl.col("game_id").cast(pl.String),
            at_home=at_home,
            margin=pl.col("home_score") - pl.col("away_score"),
            published=pl.col("home_wp"),
            published_spread=pl.col("vegas_home_wp"),
        )
    )


def cfb_plays(raw: pl.DataFrame) -> pl.DataFrame:
    """College football's plays in order, with the shared columns the study scores on."""
    return (
        raw.filter(~pl.col("type.text").is_in(["Timeout", "Unknown"]) & (pl.col("period") <= 4))
        .sort("game_id", "game_play_number")
        .with_columns(
            game=pl.col("game_id").cast(pl.String),
            at_home=pl.col("start.is_home"),
            margin=pl.col("homeFinalScore") - pl.col("awayFinalScore"),
            published=pl.col("home_wp_before_naive"),
            published_spread=pl.col("home_wp_before"),
        )
    )


LEAGUES = {
    "nfl": League(
        "nfl_model_pbp/nfl_pbp_train_{}.parquet",
        NFL_FEATURES,
        "spread_time",
        (
            {
                "eta": 0.05,
                "gamma": 0.79012017,
                "subsample": 0.9224245,
                "colsample_bytree": 5 / 12,
                "max_depth": 5,
                "min_child_weight": 7,
                "monotone_constraints": "(0,0,0,0,0,1,1,-1,-1,-1,1,-1)",
            },
            534,
        ),
        nfl_plays,
    ),
    "cfb": League(
        "espn_cfb_pbp/play_by_play_{}.parquet",
        CFB_FEATURES,
        "start.spread_time",
        (
            {
                "eta": 0.02,
                "gamma": 0.3445502,
                "subsample": 0.7204741,
                "colsample_bytree": 0.5714286,
                "max_depth": 5,
                "min_child_weight": 14,
            },
            760,
        ),
        cfb_plays,
    ),
}
NEEDED = {
    "nfl": ["game_id", "order_sequence", "home_team", "posteam", "qtr", "play_type", "home_score", "away_score"]
    + ["home_wp", "vegas_home_wp"],
    "cfb": ["game_id", "game_play_number", "type.text", "homeFinalScore", "awayFinalScore"]
    + ["home_wp_before_naive", "home_wp_before"],
}


def load(name: str, season: int, cache: Path) -> tuple[pl.DataFrame, str]:
    """One season's plays and the sha256 of the released file, downloaded once into ``cache``."""
    league = LEAGUES[name]
    asset = league.asset.format(season)
    path = cache / Path(asset).name
    if not path.exists():
        with urllib.request.urlopen(f"{RELEASES}/{asset}", timeout=300) as answer:
            path.write_bytes(answer.read())
    columns = [c for c in dict.fromkeys(NEEDED[name] + league.features) if c != "home"]
    plays = league.read(pl.read_parquet(path, columns=columns)).with_columns(
        season=pl.lit(season), home_result=(pl.col("margin").sign() + 1) / 2
    )
    keep = ["season", "game", "at_home", "home_result", "published", "published_spread", *league.features]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return plays.select(keep).with_columns(pl.col(league.features).cast(pl.Float32)), digest


def fit(
    plays: pl.DataFrame, features: list[str], settings: dict[str, Any], rounds: int, seed: int, threads: int
) -> xgb.Booster:
    """One booster on the offense's result. Tied games have no winner to learn from."""
    d = plays.filter(pl.col("home_result") != 0.5)
    won = (d["home_result"] == 1) == d["at_home"]
    data = xgb.QuantileDMatrix(d.select(features).to_numpy(), label=won.cast(pl.Float32).to_numpy())
    params = {"objective": "binary:logistic", "tree_method": "hist", "nthread": threads, "seed": seed, **settings}
    return xgb.train(params, data, num_boost_round=rounds)


def home_log_odds(booster: xgb.Booster, plays: pl.DataFrame, features: list[str]) -> np.ndarray:
    """The home team's log-odds at the start of each play."""
    offense = booster.predict(xgb.DMatrix(plays.select(features).to_numpy()), output_margin=True).astype(np.float64)
    return np.where(plays["at_home"].to_numpy(), offense, -offense)


def carried(plays: pl.DataFrame, log_odds: str, gain: float) -> pl.Expr:
    """``gain`` times this play plus the rest of the carried value of the play before, within the game."""
    return pl.col(log_odds).ewm_mean(alpha=gain, adjust=False).over("game")


def stiffer(settings: dict[str, Any], rounds: int) -> tuple[dict[str, Any], int]:
    """Larger leaves, and smaller steps with as many more of them."""
    return {**settings, "eta": settings["eta"] / 2, "min_child_weight": STIFF_WEIGHT}, rounds * 2


def contenders(
    train: pl.DataFrame,
    score: pl.DataFrame,
    features: list[str],
    settings: dict[str, Any],
    rounds: int,
    threads: int,
    fitted: tuple[str, ...] = ("averaged", "stiff", "averaged and stiff"),
) -> pl.DataFrame:
    """The home team's win probability on the plays of ``score``, one column each: today's, carried and ``fitted``."""
    games = train["game"].unique().sort()
    out: dict[str, np.ndarray] = {}
    for label, bagged, (s, n) in (
        ("today", "averaged", (settings, rounds)),
        ("stiff", "averaged and stiff", stiffer(settings, rounds)),
    ):
        if label == "today" or label in fitted:
            out[label] = home_log_odds(fit(train, features, s, n, SEED, threads), score, features)
        if bagged in fitted:
            halves = []
            for k in range(BAGS):
                half = games.sample(fraction=0.5, seed=SEED + k).to_list()
                part = train.filter(pl.col("game").is_in(half))
                halves.append(home_log_odds(fit(part, features, s, n, SEED + k, threads), score, features))
            out[bagged] = np.mean(halves, axis=0)
    frame = score.select("season", "game", "home_result", "published", "published_spread").with_columns(
        **{k: pl.Series(v) for k, v in out.items()}
    )
    frame = frame.with_columns(**{f"carried {g}": carried(frame, "today", g) for g in CARRY})
    names = [*out, *(f"carried {g}" for g in CARRY)]
    return frame.with_columns((1 / (1 + (-pl.col(n)).exp())).alias(n) for n in names)


def by_game(plays: pl.DataFrame, names: list[str]) -> pl.DataFrame:
    """Per game: plays, summed log loss, and both halves of the lag 1 correlation of changes, for each series."""
    change = {n: pl.col(n).shift(-1).over("game") - pl.col(n) for n in names}
    y = pl.col("home_result")
    d = plays.with_columns(**{f"{n}|c": e for n, e in change.items()}).with_columns(
        **{f"{n}|c2": pl.col(f"{n}|c").shift(-1).over("game") for n in names}
    )
    aggs = [pl.len().alias("plays")]
    for n in names:
        p, a, b = pl.col(n).clip(1e-6, 1 - 1e-6), pl.col(f"{n}|c"), pl.col(f"{n}|c2")
        aggs += [
            (-(y * p.log() + (1 - y) * (1 - p).log())).sum().alias(f"{n}|loss"),
            (a * b).sum().alias(f"{n}|num"),
            (pl.when(b.is_not_null()).then(a**2 + b**2).sum() / 2).alias(f"{n}|den"),
        ]
    return d.group_by("season", "game", maintain_order=True).agg(aggs)


def readings(games: pl.DataFrame, names: list[str], weights: np.ndarray | None = None) -> dict[str, dict[str, Any]]:
    """Log loss per play and lag 1 correlation of each series; with ``weights`` (draws x games), one of each a draw."""
    w = np.ones(games.height) if weights is None else weights
    plays = w @ games["plays"].to_numpy()
    return {
        n: {
            "log_loss": w @ games[f"{n}|loss"].to_numpy() / plays,
            "lag1": (w @ games[f"{n}|num"].to_numpy()) / (w @ games[f"{n}|den"].to_numpy()),
        }
        for n in names
    }


def choose(on_choice: dict[str, dict[str, Any]]) -> str:
    """The contender nearest zero at lag 1 among those that score about as well as today's."""
    most = on_choice["today"]["log_loss"] + CHOICE_SLACK
    return min((n for n, r in on_choice.items() if r["log_loss"] <= most), key=lambda n: abs(on_choice[n]["lag1"]))


def judge(games: pl.DataFrame, chosen: str) -> dict[str, Any]:
    """The rule in ``PLAN.md`` for one model, from the test seasons' games."""
    rng = np.random.default_rng(SEED)
    weights = rng.multinomial(games.height, np.full(games.height, 1 / games.height), size=DRAWS).astype(float)
    point, draws = readings(games, ["today", chosen]), readings(games, ["today", chosen], weights)
    less = {k: np.abs(r["today"]["lag1"]) - np.abs(r[chosen]["lag1"]) for k, r in (("at", point), ("draws", draws))}
    worse = {k: r[chosen]["log_loss"] - r["today"]["log_loss"] for k, r in (("at", point), ("draws", draws))}
    out: dict[str, Any] = {
        name: {"value": float(v["at"]), "range": [float(x) for x in np.quantile(v["draws"], [0.025, 0.975])]}
        for name, v in (("smaller_by", less), ("log_loss_change", worse))
    }
    checks = {
        "misses_less_in_runs": out["smaller_by"]["range"][0] > 0,
        "scores_no_worse": out["log_loss_change"]["range"][1] <= MAX_WORSE,
    }
    return {"chosen": chosen, **out, "checks": checks, "pass": chosen != "today" and all(checks.values())}


def against_published(plays: pl.DataFrame, published: str) -> dict[str, float]:
    """How far this study's version of today's model is from the published numbers of 2026."""
    d = plays.filter(pl.col("season") == 2026).drop_nulls([published, "today"])
    gap = (d["today"] - d[published]).abs()
    return {"correlation": float(np.corrcoef(d["today"], d[published])[0, 1]), "mean_gap": float(gap.mean() or 0)}


def models_of(league: League) -> tuple[tuple[str, list[str], tuple[dict[str, Any], int], str], ...]:
    """Name, inputs, settings with rounds, and published column of a league's two models."""
    without = [f for f in league.features if f != league.spread_feature]
    return (
        ("without the spread", without, NAIVE, "published"),
        ("with the spread", league.features, league.spread, "published_spread"),
    )


def study(name: str, cache: Path, threads: int) -> dict[str, Any]:
    """Both models of one league, from the released files to the verdicts."""
    league, seasons = LEAGUES[name], sorted(FIT + CHOOSE + TEST)
    read = {s: load(name, s, cache) for s in seasons}
    train = pl.concat([read[s][0] for s in FIT])
    score = pl.concat([read[s][0] for s in CHOOSE + TEST])
    out: dict[str, Any] = {"files": {league.asset.format(s): read[s][1] for s in seasons}, "models": {}}
    for model, features, (settings, rounds), published in models_of(league):
        plays = contenders(train, score, features, settings, rounds, threads)
        names = [c for c in plays.columns if c not in score.columns]
        games = by_game(plays, names)
        on_choice = readings(games.filter(pl.col("season").is_in(CHOOSE)), names)
        test = games.filter(pl.col("season").is_in(TEST))
        out["models"][model] = {
            "verdict": judge(test, choose(on_choice)),
            "choice_seasons": on_choice,
            "test_seasons": readings(test, names),
            "test_by_season": {
                s: readings(games.filter(pl.col("season") == s), ["today", choose(on_choice)]) for s in TEST
            },
            "games": {"fit": train["game"].n_unique(), "choose": games.height - test.height, "test": test.height},
            "today_against_published_2026": against_published(plays, published),
        }
        print(name, model, json.dumps(out["models"][model]["verdict"]), flush=True)
    return out


def without_tries(cache: Path, threads: int) -> dict[str, Any]:
    """After the fact: the college contenders already chosen, scored again without 2013's extra-point rows.

    The 2013 file files 6,132 tries as plays with a down of -1. No other season does, so no model learned them.
    """
    recorded = json.loads((HERE / "result_cfb.json").read_text(encoding="utf-8"))["models"]
    train = pl.concat([load("cfb", s, cache)[0] for s in FIT])
    plays = pl.concat([load("cfb", s, cache)[0] for s in TEST])
    score = plays.filter(pl.col("start.down") >= 0)

    def again(model: tuple[str, list[str], tuple[dict[str, Any], int], str]) -> tuple[str, dict[str, Any]]:
        name, features, (settings, rounds), _ = model
        chosen = recorded[name]["verdict"]["chosen"]
        names = ["today", chosen]
        games = by_game(contenders(train, score, features, settings, rounds, threads, (chosen,)), names)
        by_season = {s: readings(games.filter(pl.col("season") == s), names) for s in TEST}
        return name, {"verdict": judge(games, chosen), "test_seasons": readings(games, names), "by_season": by_season}

    with ThreadPoolExecutor(2) as pool:
        out = dict(pool.map(again, models_of(LEAGUES["cfb"])))
    return {"rows_dropped": plays.height - score.height, "models": out}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--league", choices=sorted(LEAGUES), required=True)
    parser.add_argument("--cache", type=Path, required=True, help="directory for the released files")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--without-tries", action="store_true", help="the second look at college football")
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    if args.without_tries:
        again = without_tries(args.cache, args.threads)
        (HERE / "result_cfb_without_tries.json").write_text(json.dumps(again, indent=1) + "\n", encoding="utf-8")
        return
    result = study(args.league, args.cache, args.threads)
    (HERE / f"result_{args.league}.json").write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
