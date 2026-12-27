"""How far would a college fourth-down recommendation move on other games? The rule is in ``PLAN.md``.

Fits study models only. The shipped models are read, never refitted or changed.

Usage::

    OMP_NUM_THREADS=1 uv run python tools/models/cfb_fourth_down_range/study.py --cache <dir> --workers 4
"""

from __future__ import annotations

import argparse
import hashlib
import json
import multiprocessing
import urllib.request
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest import mock

import numpy as np
import polars as pl
import xgboost as xgb

from tools.models.smoother_win_prob.study import CFB_FEATURES, LEAGUES

HERE = Path(__file__).resolve().parent
RELEASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_pbp"
FIT = tuple(range(2014, 2024))
CHOOSE_SEASON, TEST_SEASON = 2025, 2024
CHOOSE_SPLITS, TEST_SPLITS = (1, 2), (3, 4, 5)
GAMES_SCORED = 300
BAGS = 15
#: Student's t, 14 degrees of freedom, 90th percentile: the half width of an 80% range from 15 bags.
T80 = 1.3450303744546506
MULTIPLIERS = tuple(round(0.8 + 0.1 * i, 1) for i in range(13))
SEED = 20261226
SETTINGS, ROUNDS = LEAGUES["cfb"].spread
#: What ``get_4th_down_probs`` calls the inputs of the same model, in the same order as ``CFB_FEATURES``.
SHIPPED_NAMES = [
    "pos_team_receives_2H_kickoff",
    "spread_time",
    "TimeSecsRem",
    "adj_TimeSecsRem",
    "ExpScoreDiff_Time_Ratio",
    "pos_score_diff_start",
    "down",
    "distance",
    "yards_to_goal",
    "is_home",
    "pos_team_timeouts_rem_before",
    "def_pos_team_timeouts_rem_before",
    "period",
]


def fetch(season: int, cache: Path) -> Path:
    """The released plays of a season, downloaded once."""
    path = cache / f"play_by_play_{season}.parquet"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_suffix(".part")
        urllib.request.urlretrieve(f"{RELEASE}/{path.name}", part)
        part.rename(path)
    return path


def fitting_plays(raw: pl.DataFrame) -> pl.DataFrame:
    """Regulation plays with the inputs of the win probability model and whether the team with the ball won."""
    margin = pl.col("homeFinalScore") - pl.col("awayFinalScore")
    return raw.filter(
        ~pl.col("type.text").is_in(["Timeout", "Unknown"]) & (pl.col("period") <= 4) & (margin != 0)
    ).select(
        pl.col("game_id").cast(pl.Int64).alias("game"),
        ((margin > 0) == (pl.col("start.is_home") == True)).cast(pl.Float32).alias("won"),
        *[pl.col(c).cast(pl.Float32) for c in CFB_FEATURES],
    )


def fourth_downs(raw: pl.DataFrame, games: int, seed: int) -> pl.DataFrame:
    """The regulation fourth downs of a random set of games."""
    ids = raw["game_id"].unique().sort()
    drawn = ids.sample(min(games, len(ids)), seed=seed).to_list()
    return raw.filter(
        pl.col("game_id").is_in(drawn)
        & (pl.col("start.down") == 4)
        & (pl.col("period") <= 4)
        & ~pl.col("type.text").is_in(["Timeout", "Unknown"])
    )


def halves(games: np.ndarray, split: int) -> tuple[np.ndarray, np.ndarray]:
    """The games in two halves that share none, the same way every time for a split."""
    order = np.random.default_rng([SEED, split]).permutation(np.sort(games))
    return order[: len(order) // 2], order[len(order) // 2 :]


@dataclass(frozen=True)
class Job:
    """One model to fit and one set of fourth downs to score with it."""

    split: int
    role: str
    season: int
    bag: int = 0


def jobs() -> list[Job]:
    """Every model of the study: two halves a split, bags of the first half, and the same on all the games."""
    out = []
    for season, splits in ((CHOOSE_SEASON, CHOOSE_SPLITS), (TEST_SEASON, TEST_SPLITS)):
        for split in splits:
            out += [Job(split, "a", season), Job(split, "b", season)]
            out += [Job(split, "bag", season, i) for i in range(1, BAGS + 1)]
    return out + [Job(0, "a", TEST_SEASON)] + [Job(0, "bag", TEST_SEASON, i) for i in range(1, BAGS + 1)]


def game_weights(all_games: np.ndarray, job: Job) -> dict[int, int]:
    """How many times each game counts in a job's fit. A bag draws as many games as it is given, with replacement."""
    half_a, half_b = halves(all_games, job.split) if job.split else (np.sort(all_games), np.array([], dtype=int))
    pool = half_b if job.role == "b" else half_a
    if job.role == "bag":
        pool = np.random.default_rng([SEED, job.split, job.bag]).choice(pool, len(pool))
    ids, counts = np.unique(pool, return_counts=True)
    return dict(zip(ids.tolist(), counts.tolist(), strict=True))


class Replay:
    """Runs a function once per place in the call order and hands the same answers back on later passes."""

    def __init__(self, function: Any) -> None:
        self.function, self.answers, self.at = function, [], 0

    def __call__(self, *args: Any) -> Any:
        if self.at == len(self.answers):
            self.answers.append(self.function(*args))
        self.at += 1
        return self.answers[self.at - 1]


_STATE: dict[str, Any] = {}


def _start(cache: Path) -> None:
    """Load the plays and the fourth downs in a worker."""
    columns = list(
        dict.fromkeys(
            ["game_id", "type.text", "period", "homeFinalScore", "awayFinalScore", "start.is_home", *CFB_FEATURES]
        )
    )
    _STATE["plays"] = pl.concat([fitting_plays(pl.read_parquet(fetch(s, cache), columns=columns)) for s in FIT])
    _STATE["fourths"] = {
        s: fourth_downs(pl.read_parquet(fetch(s, cache)), GAMES_SCORED, SEED) for s in (CHOOSE_SEASON, TEST_SEASON)
    }
    _STATE["points"] = {}


def lead(options: Any) -> np.ndarray:
    """Win probability of going for it minus the better kick."""
    kick = options[["fg_wp", "punt_wp"]].max(axis=1)
    return (options["go_wp"] - kick).to_numpy(dtype=float)


def run(job: Job) -> tuple[Job, np.ndarray]:
    """Fit one model and give the lead of every fourth down under it."""
    from sportsdataverse.cfb import cfb_fourth_down as shipped

    plays: pl.DataFrame = _STATE["plays"]
    counts = game_weights(plays["game"].unique().to_numpy(), job)
    weight = plays["game"].replace_strict(counts, default=0, return_dtype=pl.Float32)
    used = plays.filter(weight > 0)
    data = xgb.QuantileDMatrix(
        used.select(CFB_FEATURES).to_numpy(),
        label=used["won"].to_numpy(),
        weight=weight.filter(weight > 0).to_numpy(),
        feature_names=SHIPPED_NAMES,
        nthread=1,
    )
    seed = int(np.random.default_rng([SEED, job.split, job.bag, "ab".find(job.role) + 1]).integers(2**31))
    settings = {"objective": "binary:logistic", "tree_method": "hist", "nthread": 1, "seed": seed, **SETTINGS}
    model = xgb.train(settings, data, num_boost_round=ROUNDS)
    points = _STATE["points"].setdefault(job.season, Replay(shipped._predict_ep))
    points.at = 0
    with mock.patch.object(shipped, "_wp_model", model), mock.patch.object(shipped, "_predict_ep", points):
        return job, lead(shipped.get_4th_down_probs(_STATE["fourths"][job.season]))


def shares(a: np.ndarray, b: np.ndarray, s: np.ndarray, m: float, late: np.ndarray) -> dict[str, float]:
    """How often the second lead is inside the first one's range, overall and in parts, and how often they agree."""
    inside = np.abs(a - b) <= T80 * m * s * np.sqrt(2)
    clear = np.abs(a) > T80 * m * s
    same = (a > 0) == (b > 0)
    cut = np.quantile(np.abs(a), [1 / 3, 2 / 3])
    third = np.searchsorted(cut, np.abs(a))
    return {
        "plays": len(a),
        "inside": inside.mean(),
        "inside_small_lead": inside[third == 0].mean(),
        "inside_middle_lead": inside[third == 1].mean(),
        "inside_large_lead": inside[third == 2].mean(),
        "inside_quarters_1_to_3": inside[~late].mean(),
        "inside_quarter_4": inside[late].mean(),
        "clear": clear.mean(),
        "agree_when_clear": same[clear].mean(),
        "agree_when_not_clear": same[~clear].mean(),
        "agree": same.mean(),
    }


def judge(pooled: dict[str, float]) -> dict[str, bool]:
    """The rule in ``PLAN.md``."""
    parts = [v for k, v in pooled.items() if k.startswith("inside_")]
    out = {
        "holds_what_it_says": bool(0.75 <= pooled["inside"] <= 0.85),
        "holds_in_each_part": all(0.70 <= v <= 0.90 for v in parts),
        "clear_means_clear": bool(pooled["agree_when_clear"] >= 0.90),
    }
    return {**out, "pass": all(out.values())}


def readings(leads: dict[Job, np.ndarray], splits: tuple[int, ...], season: int, late: np.ndarray, m: float) -> Any:
    """:func:`shares` pooled over the splits and for each one."""
    a, b, s = [], [], []
    for split in splits:
        a.append(leads[Job(split, "a", season)])
        b.append(leads[Job(split, "b", season)])
        s.append(np.std([leads[Job(split, "bag", season, i)] for i in range(1, BAGS + 1)], axis=0, ddof=1))
    each = [shares(x, y, z, m, late) for x, y, z in zip(a, b, s, strict=True)]
    pooled = shares(np.concatenate(a), np.concatenate(b), np.concatenate(s), m, np.tile(late, len(splits)))
    return {"pooled": pooled, "by_split": each}


def pick_multiplier(leads: dict[Job, np.ndarray], late: np.ndarray) -> tuple[float, dict[str, float]]:
    """The multiplier whose share inside is nearest 80% on the choosing splits."""
    table = {str(m): readings(leads, CHOOSE_SPLITS, CHOOSE_SEASON, late, m)["pooled"]["inside"] for m in MULTIPLIERS}
    return min(MULTIPLIERS, key=lambda m: abs(table[str(m)] - 0.80)), table


def all_games(leads: dict[Job, np.ndarray], m: float) -> dict[str, Any]:
    """With models fitted on every game: how many recommendations are clear, by size of the lead."""
    a = np.abs(leads[Job(0, "a", TEST_SEASON)])
    s = np.std([leads[Job(0, "bag", TEST_SEASON, i)] for i in range(1, BAGS + 1)], axis=0, ddof=1)
    half = T80 * m * s
    edges = [0, 0.005, 0.01, 0.02, 0.03, 0.05, 1.01]
    bins = [
        {"from": lo, "to": hi, "share_of_plays": float(at.mean()), "clear": float((a > half)[at].mean())}
        for lo, hi in zip(edges[:-1], edges[1:], strict=True)
        for at in [(a >= lo) & (a < hi)]
    ]
    return {
        "plays": len(a),
        "clear": float((a > half).mean()),
        "median_half_width": float(np.median(half)),
        "by_lead": bins,
    }


def _rounded(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _rounded(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_rounded(v) for v in value]
    return round(float(value), 4) if isinstance(value, (float, np.floating)) else value


def main() -> None:
    """Fit every model, choose the multiplier, score the test once and write ``result.json``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    files = {
        s: hashlib.sha256(fetch(s, args.cache).read_bytes()).hexdigest() for s in (*FIT, TEST_SEASON, CHOOSE_SEASON)
    }
    saved = args.cache / "fourth_down_leads.npz"
    if saved.exists():
        with np.load(saved) as stored:
            leads = {j: stored["_".join(map(str, vars(j).values()))] for j in jobs()}
    else:
        context = multiprocessing.get_context("spawn")
        with ProcessPoolExecutor(args.workers, context, _start, (args.cache,)) as pool:
            leads = dict(pool.map(run, jobs()))
        np.savez(saved, **{"_".join(map(str, vars(j).values())): v for j, v in leads.items()})
    late = {
        s: (fourth_downs(pl.read_parquet(fetch(s, args.cache)), GAMES_SCORED, SEED)["period"] == 4).to_numpy()
        for s in (CHOOSE_SEASON, TEST_SEASON)
    }
    m, table = pick_multiplier(leads, late[CHOOSE_SEASON])
    test = readings(leads, TEST_SPLITS, TEST_SEASON, late[TEST_SEASON], m)
    result = {
        "files": {str(k): v for k, v in files.items()},
        "choose": {"season": CHOOSE_SEASON, "inside_by_multiplier": table, "multiplier": m},
        "test": {"season": TEST_SEASON, **test, "rule": judge(test["pooled"])},
        "test_with_multiplier_1": readings(leads, TEST_SPLITS, TEST_SEASON, late[TEST_SEASON], 1.0)["pooled"],
        "fitted_on_all_games": all_games(leads, m),
    }
    (HERE / "result.json").write_text(json.dumps(_rounded(result), indent=2) + "\n")
    print(json.dumps(_rounded(result), indent=2))


if __name__ == "__main__":
    main()
