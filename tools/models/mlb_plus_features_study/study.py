"""Stuff+ and Command+ with inputs that differ between pitchers. The rule is in PLAN.md; nothing here ships.

python -m tools.models.mlb_plus_features_study.study prepare DOWNLOADS WORK 2015 2016 ... 2023
python -m tools.models.mlb_plus_features_study.study tune WORK            # writes selection.json; commit it
python -m tools.models.mlb_plus_features_study.study prepare DOWNLOADS WORK 2024
python -m tools.models.mlb_plus_features_study.study holdout WORK         # writes result.json, once

DOWNLOADS holds the ``mlb_statcast_{season}.parquet`` files of the public ``mlb_statcast`` release. Boosters stay in WORK.
``--sample K`` on ``tune`` keeps one pitcher in K and writes to WORK only.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb
from scipy.stats import rankdata

from sportsdataverse.mlb import mlb_pitching_constants as constants
from sportsdataverse.mlb.mlb_pitch_features import pitch_features
from sportsdataverse.mlb.mlb_stuff_plus import _to_plus
from tools.models.mlb_pitching import refit

HERE = Path(__file__).parent
ROOT = HERE.parents[2]
FIX = ROOT / "tests/fixtures/mlb_pitching"
SHIPPED = ROOT / "sportsdataverse/mlb/models"
TRAIN, TUNE, HOLDOUT = list(range(2015, 2023)), 2023, 2024
SEED, DRAWS, THREADS = 1093, 2000, 3
KEYS = ["pitcher", "pitch_type"]
COUNT = ["balls", "strikes"]
FASTBALLS = ["FF", "SI", "FC"]
MODELS = ["stuff", "command"]
STUFF_NEW = [
    "speed",
    "spin",
    "move_x",
    "move_z",
    "side",
    "height",
    "extension",
    "speed_gap",
    "move_x_gap",
    "move_z_gap",
]
COMMAND_NEW = ["plate_x_away", "plate_z_norm", "same_hand", "balls", "strikes", "pitch_type_code"]
NEW = {"stuff": STUFF_NEW, "command": COMMAND_NEW}
OLD = {"stuff": refit.FEATURES["mlb_stuff_plus"], "command": refit.FEATURES["mlb_command_plus"]}
FLOOR = {"stuff": 0.20, "command": 0.04}
SCALE = {
    "stuff": (constants.STUFF_LEAGUE_MEAN_RV, constants.STUFF_LEAGUE_SD_RV),
    "command": (constants.COMMAND_LEAGUE_MEAN_RV, constants.COMMAND_LEAGUE_SD_RV),
}
SIZES: dict[str, tuple[int, dict[str, float]]] = {
    "shipped": (400, {"max_depth": 4, "learning_rate": 0.05}),
    "larger": (600, {"max_depth": 6, "learning_rate": 0.03, "min_child_weight": 2000}),
}
WINDOWS = {"2015-2022": 2015, "2020-2022": 2020}
RESULTS = {
    "ball": ["ball", "blocked_ball", "automatic_ball", "pitchout"],
    "called_strike": ["called_strike", "automatic_strike"],
    "swinging_strike": ["swinging_strike", "swinging_strike_blocked", "foul_tip", "missed_bunt", "bunt_foul_tip"],
    "foul": ["foul", "foul_bunt"],
    "hit_by_pitch": ["hit_by_pitch"],
}
RAW = [*refit.RAW, "description", "estimated_woba_using_speedangle"]


def gate_pitchers() -> list[int]:
    """The 15 pitchers of the committed 2024 check. They never enter a fit or the choice."""
    return (
        pl.read_parquet(FIX / "pitcher_holdout_season_2024.parquet", columns=["pitcher"])["pitcher"].unique().to_list()
    )


def features(regular: pl.DataFrame) -> pl.DataFrame:
    """Shipped inputs plus the new ones, for one season's regular-season pitches."""
    df = refit._encode_categoricals(pitch_features(regular))
    side = pl.when(pl.col("p_throws") == "R").then(1.0).otherwise(-1.0)
    away = pl.when(pl.col("stand") == "R").then(1.0).otherwise(-1.0)
    df = df.with_columns(
        pl.col("release_speed").alias("speed"),
        pl.col("release_spin_rate").alias("spin"),
        (side * pl.col("pfx_x")).alias("move_x"),
        pl.col("pfx_z").alias("move_z"),
        (side * pl.col("release_pos_x")).alias("side"),
        pl.col("release_pos_z").alias("height"),
        pl.col("release_extension").alias("extension"),
        (away * pl.col("plate_x")).alias("plate_x_away"),
        (pl.col("stand") == pl.col("p_throws")).cast(pl.Float64).alias("same_hand"),
    )
    base = ["speed", "move_x", "move_z"]
    types = (
        df.filter(pl.col("pitch_type").is_not_null() & pl.col("speed").is_not_null())
        .group_by(KEYS)
        .agg(pl.len().alias("n"), pl.col(*base).mean().name.suffix("_main"))
    )
    # His most used fastball; a pitcher with none is measured against his fastest pitch type.
    main = (
        types.with_columns(pl.col("pitch_type").is_in(FASTBALLS).alias("fastball"))
        .with_columns(pl.when("fastball").then(pl.col("n").cast(pl.Float64)).otherwise("speed_main").alias("order"))
        .sort(["pitcher", "fastball", "order", "pitch_type"], descending=[False, True, True, False])
        .unique("pitcher", keep="first", maintain_order=True)
        .select("pitcher", pl.col("^.*_main$"))
    )
    return df.join(main, on="pitcher", how="left", validate="m:1", maintain_order="left").with_columns(
        (pl.col(c) - pl.col(f"{c}_main")).alias(f"{c}_gap") for c in base
    )


def result_class() -> pl.Expr:
    """The pitch's result; balls in play stay apart because they are split by expected wOBA."""
    expr = pl.lit(None, dtype=pl.String)
    for name, descriptions in RESULTS.items():
        expr = pl.when(pl.col("description").is_in(descriptions)).then(pl.lit(name)).otherwise(expr)
    return pl.when(pl.col("description") == "hit_into_play").then(pl.lit("in_play")).otherwise(expr).alias("result")


def prepare(downloads: Path, work: Path, seasons: list[int]) -> None:
    """Write one slim file per season, after checking the release digest."""
    partition = json.loads(refit.PARTITION.read_bytes())
    work.mkdir(parents=True, exist_ok=True)
    keep = sorted({*STUFF_NEW, *COMMAND_NEW, *OLD["stuff"], *OLD["command"]})
    for season in seasons:
        path = downloads / f"mlb_statcast_{season}.parquet"
        if refit.digest(path) != partition[str(season)]["sha256"]:
            raise ValueError(f"Digest mismatch for {path}")
        regular = pl.read_parquet(path, columns=RAW).filter(pl.col("game_type") == "R").sort(refit.KEY)
        if regular["game_year"].unique().to_list() != [season] or regular.n_unique(refit.KEY) != regular.height:
            raise ValueError(f"Mislabeled season or repeated pitch in {season}")
        out = features(regular).select(
            *refit.KEY,
            *KEYS,
            pl.col("run_value").cast(pl.Float32),
            result_class(),
            pl.col("estimated_woba_using_speedangle").cast(pl.Float32).alias("xwoba"),
            pl.col(keep).cast(pl.Float32),
        )
        out.write_parquet(work / f"pitches_{season}.parquet")
        print(season, out.height, flush=True)


def usable(frame: pl.DataFrame, model: str) -> pl.DataFrame:
    """Pitches complete for the shipped and the new inputs, so every model meets the same ones."""
    columns = dict.fromkeys([*OLD[model], *NEW[model]])
    return frame.filter(pl.all_horizontal(pl.col(c).is_finite() for c in columns) & pl.col("pitch_type").is_not_null())


def load(work: Path, seasons: list[int], *, drop: list[int], sample: int = 1) -> pl.DataFrame:
    frames = [
        pl.read_parquet(work / f"pitches_{s}.parquet").with_columns(pl.lit(s, dtype=pl.Int32).alias("season"))
        for s in seasons
    ]
    df = pl.concat(frames).filter(pl.col("run_value").is_finite() & ~pl.col("pitcher").is_in(drop))
    return df.filter(pl.col("pitcher") % sample == 0) if sample > 1 else df


def contact_group(edges: list[float]) -> pl.Expr:
    """Which of the 20 expected-wOBA groups a ball in play belongs to; -1 without one, and for other pitches."""
    group = pl.sum_horizontal((pl.col("xwoba") > e).cast(pl.Int32) for e in edges)
    return pl.when((pl.col("result") == "in_play") & pl.col("xwoba").is_not_null()).then(group).otherwise(-1)


def smooth_label(train: pl.DataFrame) -> pl.DataFrame:
    """Training average of ``run_value`` by count and result. A result with no class keeps its own value."""
    contact = train.filter((pl.col("result") == "in_play") & pl.col("xwoba").is_not_null())["xwoba"]
    edges = sorted({float(v) for q in range(1, 20) if (v := contact.quantile(q / 20)) is not None})
    df = train.with_columns(contact_group(edges).alias("contact"))
    mean = pl.col("run_value").mean().over([*COUNT, "result", "contact"])
    return df.with_columns(pl.when(pl.col("result").is_null()).then("run_value").otherwise(mean).alias("smoothed"))


def fit(train: pl.DataFrame, inputs: list[str], label: str, size: str) -> xgb.Booster:
    rounds, params = SIZES[size]
    fixed = {**refit.PARAMS, **params, "nthread": THREADS, "seed": SEED}
    data = xgb.QuantileDMatrix(
        train.select(inputs).to_numpy().astype(np.float32),
        label=train[label].to_numpy(),
        feature_names=inputs,
        nthread=THREADS,
    )
    return xgb.train(fixed, data, num_boost_round=rounds)


def predict(booster: xgb.Booster, frame: pl.DataFrame, inputs: list[str]) -> np.ndarray:
    matrix = xgb.DMatrix(frame.select(inputs).to_numpy().astype(np.float32), feature_names=inputs, nthread=THREADS)
    return booster.predict(matrix).astype(float)


def shipped(model: str) -> xgb.Booster:
    booster = xgb.Booster({"nthread": THREADS})
    booster.load_model(SHIPPED / f"mlb_{model}_plus.ubj")
    return booster


def arsenals(frame: pl.DataFrame, scores: list[str], minimum: int) -> pl.DataFrame:
    """One row per pitcher and pitch type: mean scores and real runs saved per 100 pitches."""
    return (
        frame.group_by(KEYS)
        .agg(pl.len().alias("n"), pl.col(scores).mean(), (-100 * pl.col("run_value").mean()).alias("saved"))
        .filter(pl.col("n") >= minimum)
        .sort(KEYS)
    )


def rho(a: np.ndarray, b: np.ndarray) -> float:
    return float(np.corrcoef(rankdata(a), rankdata(b))[0, 1])


def bootstrap(table: pl.DataFrame, scores: list[str], against: str) -> dict[str, Any]:
    """Correlations with ``against``, resampling whole pitchers. Every score meets the same draws."""
    codes = table["pitcher"].rank("dense").to_numpy().astype(int) - 1
    rows = [np.flatnonzero(codes == c) for c in range(int(codes.max()) + 1)]
    values = {s: table[s].to_numpy() for s in [*scores, against]}
    rng = np.random.default_rng(SEED)
    draws = np.empty((DRAWS, len(scores)))
    for i in range(DRAWS):
        take = np.concatenate([rows[j] for j in rng.integers(0, len(rows), len(rows))])
        draws[i] = [rho(values[s][take], values[against][take]) for s in scores]

    def span(x: np.ndarray) -> list[float]:
        return [float(v) for v in np.quantile(x, [0.025, 0.975])]

    point = {s: rho(values[s], values[against]) for s in scores}
    out: dict[str, Any] = {"arsenals": table.height, "pitchers": len(rows)}
    out["rho"] = {s: {"value": point[s], "range": span(draws[:, i])} for i, s in enumerate(scores)}
    out["gain"] = {
        s: {"value": point["new"] - point[s], "range": span(draws[:, scores.index("new")] - draws[:, i])}
        for i, s in enumerate(scores)
        if s != "new"
    }
    return out


def rmse(predicted: np.ndarray, frame: pl.DataFrame) -> float:
    return float(np.sqrt(np.mean((predicted - frame["run_value"].to_numpy()) ** 2)))


def type_average(train: pl.DataFrame, model: str) -> pl.DataFrame:
    """The simple comparison: average run value by pitch type (and count, for Command+)."""
    by = ["pitch_type"] if model == "stuff" else ["pitch_type", *COUNT]
    return train.group_by(by).agg(pl.col("run_value").mean().alias("type")).sort(by)


def add_type(frame: pl.DataFrame, table: pl.DataFrame, league: float) -> pl.DataFrame:
    by = [c for c in table.columns if c != "type"]
    joined = frame.join(table, on=by, how="left", validate="m:1", maintain_order="left")
    return joined.with_columns(pl.col("type").fill_null(league))


def tune_model(model: str, train: pl.DataFrame, tune: pl.DataFrame, output: Path) -> dict[str, Any]:
    """Fit the eight setups, choose one on 2023, then fit the two that are only compared with it."""
    train, tune = smooth_label(usable(train, model)), usable(tune, model)
    known = train["pitcher"].unique().to_list()

    def judge(booster: xgb.Booster, inputs: list[str]) -> tuple[dict[str, float], np.ndarray]:
        predicted = predict(booster, tune, inputs)
        scored = tune.select(*KEYS, "run_value", pl.Series("score", -predicted))
        big, new = arsenals(scored, ["score"], 400), scored.filter(~pl.col("pitcher").is_in(known))
        fresh = arsenals(new, ["score"], 100)
        return {
            "rho": rho(big["score"].to_numpy(), big["saved"].to_numpy()),
            "rho_new_pitchers": rho(fresh["score"].to_numpy(), fresh["saved"].to_numpy()),
            "rmse": rmse(predicted, tune),
        }, predicted

    setups: list[dict[str, Any]] = []
    best: tuple[float, dict[str, Any], xgb.Booster, np.ndarray] | None = None
    for label in ("run_value", "smoothed"):
        for window, first in WINDOWS.items():
            part = train.filter(pl.col("season") >= first)
            for size in SIZES:
                booster = fit(part, NEW[model], label, size)
                metrics, predicted = judge(booster, NEW[model])
                row = {"label": label, "window": window, "size": size, **metrics}
                setups.append(row)
                print(model, json.dumps(row), flush=True)
                if best is None or metrics["rho"] > best[0]:
                    best = (metrics["rho"], row, booster, predicted)
    assert best is not None
    _, chosen, booster, predicted = best
    path = output / f"{model}_new.ubj"
    booster.save_model(path)
    recipe = fit(train, OLD[model], "run_value", "shipped")
    recipe.save_model(output / f"{model}_recipe.ubj")
    report: dict[str, Any] = {"setups": setups, "chosen": {k: chosen[k] for k in ("label", "window", "size")}}
    report["compared"] = {"recipe": judge(recipe, OLD[model])[0], "shipped": judge(shipped(model), OLD[model])[0]}
    if model == "stuff":
        inputs = [f for f in STUFF_NEW if f not in ("side", "height")]
        part = train.filter(pl.col("season") >= WINDOWS[chosen["window"]])
        extra = fit(part, inputs, chosen["label"], chosen["size"])
        report["compared"]["new_without_release_point"] = judge(extra, inputs)[0]
    table = type_average(train, model)
    table.write_parquet(output / f"{model}_type.parquet")
    report["league_run_value"] = float(train["run_value"].to_numpy().mean())
    report["pitches"] = {"training": train.height, "tuning": tune.height}
    report["pitchers"] = {"training": len(known), "tuning": tune["pitcher"].n_unique()}
    report["centre"], report["spread"] = float(predicted.mean()), float(predicted.std())
    typed = add_type(tune, table, report["league_run_value"])
    report["compared"]["type"] = {
        "rho": rho(*(arsenals(typed, ["type"], 400).select(-pl.col("type"), "saved").to_numpy().T)),
        "rmse": rmse(typed["type"].to_numpy(), tune),
    }
    report["chance_of_passing_floor"] = floor_chance(tune, predicted, predict(shipped(model), tune, OLD[model]), model)
    report["sha256"] = {n: refit.digest(output / n) for n in sorted(p.name for p in output.glob(f"{model}_*"))}
    return report


def floor_chance(tune: pl.DataFrame, new: np.ndarray, old: np.ndarray, model: str) -> dict[str, float]:
    """How often 15 busy 2023 pitchers (2,000 pitches or more) put a score at or above the floor."""
    scored = tune.select(*KEYS, "run_value", pl.Series("new", -new), pl.Series("shipped", -old))
    busy = scored.group_by("pitcher").len().filter(pl.col("len") >= 2000)["pitcher"].sort().to_list()
    table = arsenals(scored, ["new", "shipped"], 400).filter(pl.col("pitcher").is_in(busy))
    names = table["pitcher"].unique().sort().to_numpy()
    if len(names) < 15:
        return {}
    ids, saved = table["pitcher"].to_numpy(), table["saved"].to_numpy()
    rng = np.random.default_rng(SEED)
    seen: dict[str, list[float]] = {"new": [], "shipped": []}
    for _ in range(DRAWS):
        take = np.isin(ids, rng.choice(names, 15, replace=False))
        for side, values in seen.items():
            values.append(rho(table[side].to_numpy()[take], saved[take]))
    out = {"pitchers": float(len(names)), "arsenals": float(table.height)}
    for side, values in seen.items():
        out[f"{side}_passes"] = float(np.mean(np.array(values) >= FLOOR[model]))
        out[f"{side}_mean_rho"], out[f"{side}_sd_rho"] = float(np.mean(values)), float(np.std(values))
    return out


def tune(work: Path, sample: int) -> None:
    output = work / ("boosters" if sample == 1 else f"sample_{sample}")
    output.mkdir(exist_ok=sample > 1)
    drop = gate_pitchers()
    train, check = load(work, TRAIN, drop=drop, sample=sample), load(work, [TUNE], drop=drop, sample=sample)
    versions = {"xgboost": xgb.__version__, "numpy": np.__version__, "polars": pl.__version__}
    report: dict[str, Any] = {"versions": versions, "gate_pitchers": sorted(drop)}
    for model in MODELS:
        report[model] = tune_model(model, train, check, output)
    target = HERE / "selection.json" if sample == 1 else output / "selection.json"
    target.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf8")


def plus(booster: xgb.Booster, frame: pl.DataFrame, inputs: list[str], centre: float, spread: float) -> np.ndarray:
    return _to_plus(predict(booster, frame, inputs), centre, spread)


def corner_check(booster: xgb.Booster) -> bool:
    """The existing Command+ check: a top-away corner pitch must beat a middle one."""
    test = {"pitcher": [1, 1], "batter": [9, 9], "game_pk": [1, 1], "pitch_type": ["FF", "FF"], "stand": ["R", "R"]}
    place = {"p_throws": ["R", "R"], "plate_x": [0.75, 0.0], "plate_z": [3.3, 2.5], "sz_top": [3.5] * 2}
    rest = {"sz_bot": [1.5] * 2, "balls": [0, 0], "strikes": [0, 0], "delta_run_exp": [0.0] * 2, "game_type": ["R"] * 2}
    empty = {c: [0.0, 0.0] for c in refit._STD_ZNAME}
    corner, middle = predict(booster, features(pl.DataFrame({**test, **place, **rest, **empty})), COMMAND_NEW)
    return bool(corner < middle)


def existing_checks(booster: xgb.Booster, model: str, centre: float, spread: float) -> dict[str, Any]:
    """The checks of tests/mlb on their own committed file, with their own cuts and floors."""
    pitches = pl.read_parquet(FIX / "pitcher_holdout_season_2024.parquet").filter(pl.col("game_type") == "R")
    frame = features(pitches)
    savant = pl.read_parquet(FIX / "savant_pitch_arsenal_stats_2024.parquet").select(*KEYS, "run_value_per_100")
    out: dict[str, Any] = {}
    sides = {"new": (booster, NEW[model], (centre, spread)), "shipped": (shipped(model), OLD[model], SCALE[model])}
    for side, (candidate, inputs, scale) in sides.items():
        sample = frame.drop_nulls(inputs)
        scored = sample.select(*KEYS, "run_value", pl.Series("plus", plus(candidate, sample, inputs, *scale)))
        joined = arsenals(scored, ["plus"], 10).join(savant, on=KEYS, validate="1:1")
        mean = float(scored["plus"].to_numpy().mean())
        value = rho(joined["plus"].to_numpy(), joined["run_value_per_100"].to_numpy())
        out[side] = {"mean": mean, "mean_ok": abs(mean - 100) <= 0.5, "arsenals": joined.height, "rho": value}
        out[side]["rho_ok"] = joined.height >= 20 and value >= FLOOR[model]
    if model == "command":
        out["new"]["corner_ok"] = corner_check(booster)
    return out


def within_types(table: pl.DataFrame, scores: list[str], against: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for (name,), group in sorted(table.group_by("pitch_type"), key=lambda item: str(item[0][0])):
        if group.height >= 20:
            out[str(name)] = {"arsenals": group.height}
            out[str(name)] |= {s: rho(group[s].to_numpy(), group[against].to_numpy()) for s in scores if s != "type"}
    return out


def next_year(first: pl.DataFrame, second: pl.DataFrame, scores: list[str]) -> dict[str, Any]:
    """2023 scores against 2024 runs saved, pitchers with 500 pitches in both."""
    sides = [
        d.group_by("pitcher")
        .agg(pl.len().alias("n"), pl.col(scores).mean(), (-100 * pl.col("run_value").mean()).alias("saved"))
        .filter(pl.col("n") >= 500)
        for d in (first, second)
    ]
    paired = (
        sides[0].join(sides[1].select("pitcher", pl.col("saved").alias("saved_next")), on="pitcher").sort("pitcher")
    )
    return bootstrap(paired, [*scores, "saved"], "saved_next")


def holdout_model(model: str, work: Path, choice: dict[str, Any]) -> dict[str, Any]:
    """Every number the rule names for one model, and the verdict."""
    folder = work / "boosters"
    for name, expected in choice["sha256"].items():
        if refit.digest(folder / name) != expected:
            raise ValueError(f"{name} is not the file in selection.json")
    new, recipe = xgb.Booster({"nthread": THREADS}), xgb.Booster({"nthread": THREADS})
    new.load_model(folder / f"{model}_new.ubj")
    recipe.load_model(folder / f"{model}_recipe.ubj")
    table = pl.read_parquet(folder / f"{model}_type.parquet")
    boosters = {"new": (new, NEW[model]), "shipped": (shipped(model), OLD[model]), "recipe": (recipe, OLD[model])}
    scores = [*boosters, "type"]

    def score(season: int) -> tuple[pl.DataFrame, dict[str, float], np.ndarray]:
        frame = add_type(usable(load(work, [season], drop=[]), model), table, choice["league_run_value"])
        predicted = {s: predict(b, frame, inputs) for s, (b, inputs) in boosters.items()}
        misses = {s: rmse(p, frame) for s, p in predicted.items()} | {"type": rmse(frame["type"].to_numpy(), frame)}
        kept = frame.select(*KEYS, "run_value", -pl.col("type"), *(pl.Series(s, -p) for s, p in predicted.items()))
        return kept, misses, predicted["new"]

    scored, misses, predicted = score(HOLDOUT)
    misses["average"] = rmse(np.full(scored.height, choice["league_run_value"]), scored)
    savant = pl.read_parquet(FIX / "savant_pitch_arsenal_stats_2024.parquet").select(*KEYS, "run_value_per_100")
    league = arsenals(scored, scores, 10).join(savant, on=KEYS, validate="1:1").sort(KEYS)
    earlier = pl.concat([pl.read_parquet(work / f"pitches_{s}.parquet", columns=["pitcher"]) for s in [*TRAIN, TUNE]])
    fresh = scored.filter(~pl.col("pitcher").is_in(earlier["pitcher"].unique().to_list()))
    out: dict[str, Any] = {"existing": existing_checks(new, model, choice["centre"], choice["spread"])}
    out["league"] = bootstrap(league, scores, "run_value_per_100")
    out["rmse"], out["pitches"] = misses, scored.height
    out["new_pitchers"] = bootstrap(arsenals(fresh, scores, 100), scores, "saved")
    out["within_types"] = within_types(league, scores, "run_value_per_100")
    out["next_year"] = next_year(score(TUNE)[0], scored, scores)
    out["league_mean_plus"] = float(_to_plus(predicted, choice["centre"], choice["spread"]).mean())
    gain = out["league"]["gain"]
    verdict = {
        "a_existing_checks": all(v for k, v in out["existing"]["new"].items() if k.endswith("_ok")),
        "b_league_gain": min(gain["shipped"]["range"][0], gain["type"]["range"][0]) > 0,
        "c_rmse": misses["new"] < misses["type"],
        "d_new_pitchers": out["new_pitchers"]["rho"]["new"]["range"][0] > 0,
    }
    out["verdict"] = verdict | {"better": all(verdict.values())}
    return out


def holdout(work: Path) -> None:
    """Score 2024 once: refuse without a committed selection, or when a result exists."""
    selection, result = HERE / "selection.json", HERE / "result.json"
    if result.exists():
        raise SystemExit("2024 has been scored. PLAN.md allows one look.")
    committed = subprocess.run(["git", "show", f"HEAD:./{selection.name}"], cwd=HERE, capture_output=True, check=True)
    if committed.stdout != selection.read_bytes():
        raise SystemExit("Commit selection.json first.")
    choice = json.loads(selection.read_bytes())
    report = {model: holdout_model(model, work, choice[model]) for model in MODELS}
    result.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf8")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    step = commands.add_parser("prepare")
    step.add_argument("downloads", type=Path)
    step.add_argument("work", type=Path)
    step.add_argument("seasons", type=int, nargs="+")
    step = commands.add_parser("tune")
    step.add_argument("work", type=Path)
    step.add_argument("--sample", type=int, default=1)
    commands.add_parser("holdout").add_argument("work", type=Path)
    args = parser.parse_args(argv)
    if args.command == "prepare":
        prepare(args.downloads, args.work, args.seasons)
    elif args.command == "tune":
        tune(args.work, args.sample)
    else:
        holdout(args.work)


if __name__ == "__main__":
    main()
