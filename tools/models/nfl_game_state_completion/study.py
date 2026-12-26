"""Can we give the NFL passing box an honest expected completion percentage from what ESPN sends for every pass?

Part ``situation`` reads the game situation only (rule in ``PLAN.md``). Part ``play_text`` adds what the play text says
of every throw: short or deep, middle or not, passer hit or not (rule in ``PLAN_PLAY_TEXT.md``).

Reads nflverse's published plays only, from a folder of already downloaded files, and stops if one is missing. The
shipped models are not read, refitted or changed.

Usage::

    uv run python tools/models/nfl_game_state_completion/study.py --plays <dir> --part situation
    uv run python tools/models/nfl_game_state_completion/study.py --plays <dir> --part play_text

``<dir>`` holds ``play_by_play_<season>.parquet`` from the ``pbp`` release of nflverse-data.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

HERE = Path(__file__).resolve().parent
FIRST_SEASON = 2006
CHOOSE = (2018, 2019, 2020, 2021, 2022)
#: The college game-state model's inputs, by the same names (``cfb_pbp.CFBPlayProcess.__process_cpoe``).
FEATURES = [
    "down",
    "distance",
    "yards_to_goal",
    "score_diff",
    "seconds_remaining",
    "is_home",
    "period",
    "passing_down",
]
ERAS = ["era_2014_2017", "era_since_2018"]
WORDS = ["deep", "middle"]
#: The college game-state model's settings.
PARAMS: dict[str, Any] = {
    "objective": "binary:logistic",
    "eval_metric": "logloss",
    "eta": 0.025,
    "gamma": 5,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "max_depth": 4,
    "min_child_weight": 6,
    "tree_method": "hist",
    "seed": 20261226,
}
TREES = tuple(range(50, 801, 50))
RECENT_SEASONS = 8
TABLE_SEASONS = 5
DISTANCE_CUTS = [2, 6, 9, 10, 15]
MIN_ATTEMPTS = 15
MIN_GAIN = 0.02
MAX_SLICE_GAP, MAX_OVERALL_GAP, MAX_SEASON_GAP = 0.025, 0.015, 0.02
DRAWS = 1000
SEED = 20261226

COLUMNS = [
    "game_id",
    "play_id",
    "season",
    "play_type",
    "pass_attempt",
    "sack",
    "two_point_attempt",
    "qb_spike",
    "complete_pass",
    "down",
    "ydstogo",
    "yardline_100",
    "score_differential",
    "game_seconds_remaining",
    "posteam",
    "home_team",
    "qtr",
    "pass_length",
    "pass_location",
    "qb_hit",
    "passer_player_id",
    "cpoe",
]


@dataclass(frozen=True)
class Contender:
    """One way to fit the model: its inputs, and how many past seasons it may read (``None`` for all)."""

    name: str
    features: tuple[str, ...]
    seasons: int | None = None


@dataclass(frozen=True)
class Part:
    """One plan: what competes, which seasons are scored, and how strict the written rule is."""

    contenders: tuple[Contender, ...]
    #: Seasons for the log loss and passer-game parts of the rule, and for the honesty and steadiness parts.
    test: tuple[int, ...]
    calibration: tuple[int, ...]
    rivals: tuple[str, ...]
    min_slice: int = 1
    min_gain: float = 0.0


ERA_CONTENDER = Contender("situation_and_era", (*FEATURES, *ERAS))
PARTS = {
    "situation": Part(
        (Contender("situation", tuple(FEATURES)), ERA_CONTENDER, Contender("recent", tuple(FEATURES), RECENT_SEASONS)),
        test=(2023, 2024, 2025),
        calibration=(2023, 2024, 2025),
        rivals=("constant", "table"),
    ),
    "play_text": Part(
        (
            Contender("words", (*FEATURES, *ERAS, *WORDS)),
            Contender("words_and_hit", (*FEATURES, *ERAS, *WORDS, "qb_hit")),
        ),
        test=(2026,),
        calibration=(2023, 2024, 2025, 2026),
        rivals=("constant", "situation", "words_table"),
        min_slice=1000,
        min_gain=MIN_GAIN,
    ),
}


def passes(plays: pl.DataFrame) -> pl.DataFrame:
    """Every pass thrown, with the model's inputs, the label ``y`` and what the scoring needs."""
    down, togo = pl.col("down"), pl.col("ydstogo")
    kept = plays.filter(
        pl.col("play_type") == "pass",
        pl.col("pass_attempt") == 1,
        pl.col("sack") == 0,
        pl.col("two_point_attempt") == 0,
        pl.col("qb_spike") == 0,
    )
    return kept.select(
        "game_id",
        "play_id",
        pl.col("season").cast(pl.Int32),
        pl.col("passer_player_id").alias("passer"),
        (pl.col("cpoe") / 100).alias("cpoe_with_depth"),
        pl.col("complete_pass").cast(pl.Float64).alias("y"),
        down.cast(pl.Float64),
        togo.cast(pl.Float64).alias("distance"),
        pl.col("yardline_100").cast(pl.Float64).alias("yards_to_goal"),
        pl.col("score_differential").cast(pl.Float64).alias("score_diff"),
        pl.col("game_seconds_remaining").cast(pl.Float64).alias("seconds_remaining"),
        (pl.col("posteam") == pl.col("home_team")).cast(pl.Float64).alias("is_home"),
        pl.col("qtr").cast(pl.Float64).alias("period"),
        (((down == 2) & (togo >= 8)) | ((down >= 3) & (togo >= 5))).cast(pl.Float64).alias("passing_down"),
        pl.col("season").is_between(2014, 2017).cast(pl.Float64).alias("era_2014_2017"),
        (pl.col("season") >= 2018).cast(pl.Float64).alias("era_since_2018"),
        (pl.col("pass_length") == "deep").cast(pl.Float64).alias("deep"),
        (pl.col("pass_location") == "middle").cast(pl.Float64).alias("middle"),
        pl.col("qb_hit").cast(pl.Float64),
    ).sort("season", "game_id", "play_id")


def load(folder: Path, seasons: Iterable[int]) -> tuple[pl.DataFrame, dict[str, str]]:
    """The passes of ``seasons`` and the sha256 of each file read. A missing file raises: there is no second source."""
    frames, hashes = [], {}
    for season in seasons:
        path = folder / f"play_by_play_{season}.parquet"
        hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        frames.append(passes(pl.read_parquet(path, columns=COLUMNS)))
    return pl.concat(frames), hashes


def log_loss(y: np.ndarray, p: np.ndarray) -> np.ndarray:
    """The log loss of each pass."""
    p = np.clip(p, 1e-6, 1 - 1e-6)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def matrix(rows: pl.DataFrame, features: Sequence[str]) -> xgb.DMatrix:
    """The model's inputs in order, with the label."""
    return xgb.DMatrix(rows.select(features).to_numpy(), label=rows["y"].to_numpy(), feature_names=list(features))


def before(rows: pl.DataFrame, season: int, seasons: int | None) -> pl.DataFrame:
    """The passes thrown before ``season``, from the last ``seasons`` seasons when given."""
    past = rows.filter(pl.col("season") < season)
    return past if seasons is None else past.filter(pl.col("season") >= season - seasons)


def fit(rows: pl.DataFrame, contender: Contender, season: int, trees: int) -> xgb.Booster:
    """The contender fitted on the seasons before ``season``."""
    train = before(rows, season, contender.seasons)
    return xgb.train(PARAMS, matrix(train, contender.features), num_boost_round=trees)


def choose(rows: pl.DataFrame, contenders: Sequence[Contender]) -> dict[str, Any]:
    """The log loss of every contender and tree count over the choosing seasons, and the lowest."""
    table: dict[str, dict[str, float]] = {}
    for contender in contenders:
        losses: dict[int, list[np.ndarray]] = {t: [] for t in TREES}
        for season in CHOOSE:
            model = fit(rows, contender, season, max(TREES))
            held = rows.filter(pl.col("season") == season)
            data, y = matrix(held, contender.features), held["y"].to_numpy()
            for trees in TREES:
                losses[trees].append(log_loss(y, model.predict(data, iteration_range=(0, trees))))
        table[contender.name] = {str(t): float(np.concatenate(v).mean()) for t, v in losses.items()}
    name, trees = min(((n, t) for n, row in table.items() for t in row), key=lambda k: table[k[0]][k[1]])
    return {"log_loss": table, "contender": name, "trees": int(trees)}


def rates(rows: pl.DataFrame, season: int, keys: list[str], name: str) -> pl.DataFrame:
    """The completion percentage in each cell of ``keys`` over the five seasons before ``season``."""
    return before(rows, season, TABLE_SEASONS).group_by(keys).agg(pl.col("y").mean().alias(name))


def distance_group(rows: pl.DataFrame) -> pl.DataFrame:
    """Adds the distance group of the down-and-distance table (0 for 1 to 2 yards, up to 5 for 16 or more)."""
    return rows.with_columns(
        pl.sum_horizontal((pl.col("distance") > c).cast(pl.Int8) for c in DISTANCE_CUTS).alias("distance_group")
    )


def score_tests(rows: pl.DataFrame, contender: Contender, trees: int, seasons: Iterable[int]) -> pl.DataFrame:
    """The passes of ``seasons`` with the model's chance ``p`` and every rival's, each from earlier seasons only.

    ``situation`` is the first part's chosen model, at the same number of trees.
    """
    rows = distance_group(rows)
    out = []
    for season in seasons:
        held = rows.filter(pl.col("season") == season)
        constant = float(rows.filter(pl.col("season") == season - 1)["y"].mean())  # type: ignore[arg-type]
        for keys, name in ((["down", "distance_group"], "table"), ([*WORDS, "qb_hit"], "words_table")):
            held = held.join(
                rates(rows, season, keys, name), on=keys, how="left", nulls_equal=True, maintain_order="left"
            ).with_columns(pl.col(name).fill_null(constant))
        chances = {
            name: fit(rows, c, season, trees).predict(matrix(held, c.features))
            for name, c in {"p": contender, "situation": ERA_CONTENDER}.items()
        }
        out.append(
            held.with_columns(
                *(pl.Series(n, v, dtype=pl.Float64) for n, v in chances.items()), pl.lit(constant).alias("constant")
            )
        )
    return pl.concat(out)


def game_draws(games: np.ndarray, seed: int = SEED) -> list[np.ndarray]:
    """``DRAWS`` resamples of whole games, as row numbers."""
    _, code = np.unique(games, return_inverse=True)
    order = np.argsort(code, kind="stable")
    counts = np.bincount(code)
    parts = np.split(order, np.cumsum(counts)[:-1])
    rng = np.random.default_rng(seed)
    return [np.concatenate([parts[i] for i in rng.integers(0, len(parts), len(parts))]) for _ in range(DRAWS)]


def ranged(value: Callable[[np.ndarray], float], n: int, draws: list[np.ndarray]) -> dict[str, float]:
    """A statistic of row numbers, with its 95% range over the resamples."""
    low, high = np.percentile([value(d) for d in draws], [2.5, 97.5])
    return {"value": float(value(np.arange(n))), "low": float(low), "high": float(high)}


def gaps(scored: pl.DataFrame) -> dict[str, dict[str, tuple[float, int]]]:
    """Chance minus outcome and the number of passes, overall and within each slice."""
    gap = (pl.col("p") - pl.col("y")).mean().alias("gap")
    slices = {
        "tenth of chances": (pl.col("p").rank("ordinal") - 1) * 10 // pl.len() + 1,
        "down": pl.col("down").cast(pl.Int8),
        "quarter": pl.col("period").cast(pl.Int8),
        "home": pl.col("is_home").cast(pl.Int8),
        "fifth of the field": ((pl.col("yards_to_goal") - 1) // 20).clip(0, 4).cast(pl.Int8),
        "deep": pl.col("deep").cast(pl.Int8),
        "middle": pl.col("middle").cast(pl.Int8),
        "hit": pl.col("qb_hit").cast(pl.Int8),
        "season": pl.col("season"),
    }
    out = {"overall": {"all": (float(scored.select(gap).item()), scored.height)}}
    for name, key in slices.items():
        rows = scored.group_by(key.alias("key")).agg(gap, pl.len().alias("n")).sort("key")
        out[name] = {str(k): (g, n) for k, g, n in rows.iter_rows()}
    return out


def passer_games(scored: pl.DataFrame) -> pl.DataFrame:
    """One row a passer and game with enough throws: completion percentage, and versions of it over expected.

    nflverse's CPOE covers the throws it could score; the others cover every throw.
    """
    return (
        scored.filter(pl.col("passer").is_not_null())
        .group_by("game_id", "season", "passer", maintain_order=True)
        .agg(
            pl.len().alias("attempts"),
            pl.col("y").mean().alias("completion"),
            pl.col("p").mean().alias("expected"),
            (pl.col("y") - pl.col("p")).mean().alias("cpoe"),
            (pl.col("y") - pl.col("words_table")).mean().alias("cpoe_words_table"),
            pl.col("cpoe_with_depth").mean(),
        )
        .filter(pl.col("attempts") >= MIN_ATTEMPTS, pl.col("cpoe_with_depth").is_not_null())
    )


def corr(a: np.ndarray, b: np.ndarray) -> float:
    """Pearson correlation."""
    return float(np.corrcoef(a, b)[0, 1])


def auc(y: np.ndarray, p: np.ndarray) -> float:
    """How often a completed pass has a higher chance than an incomplete one, ties counted half."""
    rank = pl.Series(p).rank("average").to_numpy()
    hits = y.sum()
    return float((rank[y == 1].sum() - hits * (hits + 1) / 2) / (hits * (len(y) - hits)))


def seasons_report(scored: pl.DataFrame) -> dict[str, Any]:
    """How much the expected percentage differs between passers, and what repeats from one season to the next."""
    per = (
        scored.filter(pl.col("passer").is_not_null())
        .group_by("season", "passer")
        .agg(
            pl.len().alias("attempts"),
            pl.col("y").mean().alias("completion"),
            pl.col("p").mean().alias("expected"),
            (pl.col("y") - pl.col("p")).mean().alias("cpoe"),
            pl.col("cpoe_with_depth").mean(),
        )
        .filter(pl.col("attempts") >= 200)
    )
    pairs = per.join(per.with_columns(pl.col("season") - 1), on=["season", "passer"], suffix="_next")
    names = ("completion", "cpoe", "cpoe_with_depth")
    return {
        "passer_seasons": per.height,
        "expected_sd": float(per["expected"].std()),  # type: ignore[arg-type]
        "agreement_with_depth": {
            n: corr(per[n].to_numpy(), per["cpoe_with_depth"].to_numpy()) for n in ("completion", "cpoe")
        },
        "next_season_pairs": pairs.height,
        "next_season": {n: corr(pairs[n].to_numpy(), pairs[f"{n}_next"].to_numpy()) for n in names},
    }


#: What the first plan's honesty check names; the second adds the words.
SITUATION_SLICES = ("tenth of chances", "down", "quarter", "home", "fifth of the field")


def judge(scored: pl.DataFrame, part: Part) -> dict[str, Any]:
    """Every part of the rule on the scored passes."""
    test = scored.filter(pl.col("season").is_in(part.test))
    y = test["y"].to_numpy()
    draws = game_draws(test["game_id"].to_numpy())
    loss = {n: log_loss(y, test[n].to_numpy()) for n in ("p", *part.rivals)}
    beats = {}
    for rival in part.rivals:
        diff = loss["p"] - loss[rival]
        beats[rival] = ranged(lambda d, diff=diff: float(diff[d].mean()), len(y), draws)  # type: ignore[misc]

    gap = gaps(scored.filter(pl.col("season").is_in(part.calibration)))
    named = (*SITUATION_SLICES, *(("deep", "middle", "hit") if part.min_gain else ()))
    judged = {f"{n}: {k}": g for n in named for k, (g, size) in gap[n].items() if size >= part.min_slice}
    worst = max(judged, key=lambda k: abs(judged[k]))

    box = passer_games(test)
    c = {n: box[n].to_numpy() for n in ("completion", "cpoe", "cpoe_words_table", "cpoe_with_depth")}
    earns = ranged(
        lambda d: corr(c["cpoe"][d], c["cpoe_with_depth"][d]) - corr(c["completion"][d], c["cpoe_with_depth"][d]),
        box.height,
        game_draws(box["game_id"].to_numpy()),
    )
    rule = {
        "beats_the_rivals": all(v["high"] < 0 for v in beats.values()),
        "honest": abs(judged[worst]) <= MAX_SLICE_GAP and abs(gap["overall"]["all"][0]) <= MAX_OVERALL_GAP,
        "steady": all(abs(g) <= MAX_SEASON_GAP for g, _ in gap["season"].values()),
        "earns_its_place": earns["low"] > 0 and earns["value"] >= part.min_gain,
    }
    return {
        "passes": len(y),
        "games": test["game_id"].n_unique(),
        "log_loss": {n: float(v.mean()) for n, v in loss.items()},
        "log_loss_minus_rival": beats,
        "auc": {n: auc(y, test[n].to_numpy()) for n in ("p", "situation", "words_table", "table")},
        "chance_minus_outcome": gap,
        "worst_slice": {"slice": worst, "gap": judged[worst]},
        "passer_games": {
            "count": box.height,
            "expected_sd": float(box["expected"].std()),  # type: ignore[arg-type]
            "agreement_with_depth": {n: corr(c[n], c["cpoe_with_depth"]) for n in c if n != "cpoe_with_depth"},
            "cpoe_minus_completion": earns,
        },
        "passer_seasons": seasons_report(scored),
        "rule": rule,
        "verdict": "pass" if all(rule.values()) else "fail",
    }


def main() -> None:
    """Choose on 2018 to 2022, score the part's test seasons once, write its result file."""
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--plays", type=Path, required=True, help="folder of nflverse play_by_play_<season>.parquet files")
    ap.add_argument("--part", choices=sorted(PARTS), required=True)
    ap.add_argument("--choose-only", action="store_true", help="stop before any test season is scored")
    args = ap.parse_args()
    part = PARTS[args.part]
    last = max(CHOOSE) if args.choose_only else max(part.calibration)
    rows, hashes = load(args.plays, range(FIRST_SEASON, last + 1))
    chosen = choose(rows.filter(pl.col("season") <= max(CHOOSE)), part.contenders)
    print(json.dumps(chosen, indent=1))
    if args.choose_only:
        return
    contender = next(c for c in part.contenders if c.name == chosen["contender"])
    result = {
        "source": "nflverse-data release pbp, read December 26, 2026",
        "sha256": hashes,
        "chosen": chosen,
        "test": judge(score_tests(rows, contender, chosen["trees"], part.calibration), part),
    }
    (HERE / f"result_{args.part}.json").write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(result["test"], indent=1))


if __name__ == "__main__":
    main()
