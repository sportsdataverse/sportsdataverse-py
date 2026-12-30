"""Review frozen MLB candidate ranks and paired 2025-to-2026 forward signal.

Usage: python -m tools.models.mlb_pitching.forward_review DOWNLOADS CANDIDATES OUTPUT
The command writes evidence only. A failed calibration or signed rank check exits 1.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import rankdata

from tools.models.mlb_pitching import evaluate as ev
from tools.models.mlb_pitching import refit

YEARS = (2025, 2026)
CARDS = Path(__file__).with_name("candidates")


def replay_deltas(original: pl.DataFrame, replay: pl.DataFrame) -> dict[str, float]:
    """Measure drift in the same returning pitchers, independent of file order."""
    inputs = ["pitcher", "n", "saved", "n_next", "saved_next"]
    scores = ["shipped", "candidate", "shipped_next", "candidate_next"]
    left, right = original.sort("pitcher"), replay.sort("pitcher")
    for frame in (left, right):
        if frame.is_empty() or frame["pitcher"].n_unique() != frame.height:
            raise ValueError("Expected unique returning pitchers")
        values = frame.select(inputs + scores)
        if (
            values.drop_nulls().height != values.height
            or not values.select(pl.all_horizontal(pl.all().is_finite()).all()).item()
        ):
            raise ValueError("Incomplete replay")
    if not left.select(inputs).equals(right.select(inputs)):
        raise ValueError("Different pitcher samples or references")
    return {key: float((left[key] - right[key]).abs().max()) for key in scores}


def compare_registered() -> dict:
    """Distinguish byte differences from prediction changes in both recorded refits."""
    output = {}
    for model in ev.FLOORS:
        frames = []
        digests = []
        for label, directory in (("original", CARDS), ("replay", CARDS / "replay")):
            folder = ev.FIX / "forward" / label
            row = json.loads((folder / "review.json").read_bytes())[model]
            card = json.loads((directory / f"{model}.card.json").read_bytes())
            if (
                row["partition_sha256"] != refit.partition_digest()
                or row["partition_sha256"] != card["partition_sha256"]
                or row["candidate_sha256"] != card["sha256"]
                or row["shipped_sha256"] != refit.digest(ev.SHIPPED / f"{model}.ubj")
                or any(
                    row[str(year)]["reference_sha256"]
                    != refit.digest(ev.FIX / f"savant_pitch_arsenal_stats_{year}.parquet")
                    for year in YEARS
                )
            ):
                raise ValueError(f"Unregistered inputs for {model} {label}")
            digests.append(row["candidate_sha256"])
            frames.append(pl.read_csv(folder / f"{model}_returners.csv"))
        output[model] = {
            "same_bytes": digests[0] == digests[1],
            "pitchers": frames[0].height,
            "max_absolute_delta": replay_deltas(*frames),
        }
    return output


def _rho(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    """One Spearman correlation per paired bootstrap sample. Average tied ranks."""
    x, y = (rankdata(v, axis=1) for v in (a, b))
    x -= x.mean(axis=1, keepdims=True)
    y -= y.mean(axis=1, keepdims=True)
    with np.errstate(divide="ignore", invalid="ignore"):
        denominator = np.sqrt((x * x).sum(axis=1) * (y * y).sum(axis=1))
        correlations: np.ndarray = (x * y).sum(axis=1) / denominator
        return correlations


def paired(pitchers: pl.DataFrame) -> dict:
    """Each draw takes a pitcher with both 2025 scores and the same observed 2026 outcome."""
    if pitchers.height < 20 or pitchers["pitcher"].n_unique() != pitchers.height:
        raise ValueError("Expected unique returning pitchers")
    if (
        pitchers.filter((pl.col("n") < 500) | (pl.col("n_next") < 500)).height
        or pitchers.drop_nulls().height != pitchers.height
    ):
        raise ValueError("Each pitcher needs 500 eligible pitches in both seasons")
    data = pitchers.sort("pitcher").select("shipped", "candidate", "saved_next").to_numpy()
    if not np.isfinite(data).all():
        raise ValueError("Missing paired observations")
    draws = np.random.default_rng(1093).integers(0, len(data), (2000, len(data)))
    a, b, y = np.moveaxis(data[np.vstack([np.arange(len(data)), draws])], -1, 0)
    old, new = _rho(a, y), _rho(b, y)
    delta = new - old
    if not np.isfinite(delta).all():
        raise ValueError("Undefined forward correlation")
    return {
        "returners": len(data),
        "shipped": old[0],
        "candidate": new[0],
        "change": delta[0],
        "change_interval_95": np.quantile(delta[1:], [0.025, 0.975]).tolist(),
    }


def _season(model: str, year: int, frame: pl.DataFrame, board: pl.DataFrame, card: dict) -> dict:
    """Compare on the same eligible pitches. Positive Plus must agree with positive pitcher value."""
    if frame.height != card["coverage"][str(year)]["usable"]:
        raise ValueError(f"Coverage mismatch for {model} in {year}")
    arsenal = ev._arsenals(frame).join(board, on=ev.KEYS, validate="1:1")
    if arsenal.height < 20:
        raise ValueError("Insufficient Savant coverage")
    if arsenal["run_value_per_100"].null_count() or not arsenal["run_value_per_100"].is_finite().all():
        raise ValueError("Invalid Savant rates")
    metrics = {}
    for side in ev.SIDES:
        mean = float(frame[side].to_numpy().mean())
        rank = ev._rho(arsenal, side, "run_value_per_100")
        metrics[side] = {
            "mean_plus": mean,
            "rmse": ev.constants.rmse(frame[side + "_rv"].to_numpy(), frame["run_value"].to_numpy()),
            "signed_rho": rank,
            "calibrated": abs(mean - 100) <= 0.5,
            "passes_rank": bool(rank >= ev.FLOORS[model]),
        }
    np.testing.assert_allclose(
        metrics["candidate"]["rmse"], card["holdout_metrics"][str(year)]["rmse"], rtol=0, atol=1e-12
    )
    return {"eligible": frame.height, "matched": arsenal.height, **metrics}


def _load(downloads: Path, year: int) -> pl.DataFrame:
    path = downloads / f"mlb_statcast_{year}.parquet"
    record = json.loads(refit.PARTITION.read_bytes())[str(year)]
    if record["split"] != "holdout" or refit.digest(path) != record["sha256"]:
        raise ValueError(f"Expected pinned holdout in {year}")
    return refit.prepare(pl.read_parquet(path, columns=refit.RAW), year)


def _registered(candidates: Path) -> dict:
    def read(directory: Path) -> dict:
        return {name: json.loads((directory / f"{name}.card.json").read_bytes()) for name in refit.FEATURES}

    cards = read(candidates)
    # New evidence augments the exact registered replay without replacing
    # any original card field or accepting a mixture of old and new runs.
    replay = read(CARDS / "replay")
    evidence = json.loads((CARDS / "replay" / "ordered_inputs.json").read_bytes())
    ordered = {name: {**evidence[name], **card} for name, card in replay.items()}
    if cards not in (read(CARDS), replay, ordered):
        raise ValueError("Expected a complete registered candidate pair")
    for name, card in cards.items():
        if (
            card["model_type"] != name
            or card["training_seasons"] != list(range(2015, 2025))
            or card["holdout_seasons"] != list(YEARS)
        ):
            raise ValueError(f"Unexpected season partition for {name}")
    return cards


def _references(directory: Path) -> dict[int, Path]:
    digests = {
        2025: "ea12d6479a5cfac6c9a9792fe20175f0d9786e0899ad164f2360a1c170fe86a8",
        2026: "2d0151a9fafb98e50ee1016533be8dd92c26543a29814f45f3f435ff693d2b2b",
    }
    boards = {year: directory / f"savant_pitch_arsenal_stats_{year}.parquet" for year in YEARS}
    for year, path in boards.items():
        if refit.digest(path) != digests[year]:
            raise ValueError(f"Wrong Savant pitcher reference for {year}")
    return boards


def review(downloads: Path, candidates: Path, references: Path, output: Path) -> dict:
    """Replay the registered artifacts and frozen holdout without retuning."""
    if output.exists():
        raise FileExistsError(output)
    cards = _registered(candidates)
    held = {year: _load(downloads, year) for year in YEARS}
    boards = _references(references)
    result = {}
    frames = {}
    for model, features in refit.FEATURES.items():
        card = cards[model]
        report = {
            "shipped_sha256": refit.digest(ev.SHIPPED / f"{model}.ubj"),
            "candidate_sha256": card["sha256"],
            "partition_sha256": refit.partition_digest(),
            "rank_floor": ev.FLOORS[model],
            "regression": ev.oracle(
                pl.read_parquet(ev.FIX / "pitcher_holdout_season_2024.parquet"),
                pl.read_parquet(ev.FIX / "savant_pitch_arsenal_stats_2024.parquet"),
                model,
                candidates,
            ),
        }
        players = []
        for year, frame in held.items():
            eligible = refit.complete(frame, features)
            if "ordered_inputs_sha256" in card:
                eligible = eligible.sort(refit.KEY)
                if refit.input_digests(eligible, features) != card["ordered_inputs_sha256"][str(year)]:
                    raise ValueError(f"Changed ordered holdout inputs for {model} in {year}")
            rated = ev.score(eligible, model, candidates)
            report[str(year)] = {
                "reference_sha256": refit.digest(boards[year]),
                **_season(model, year, rated, pl.read_parquet(boards[year]), card),
            }
            players.append(ev.pitchers(rated, model).filter(pl.col("n") >= 500))
        common = players[0].join(players[1], on="pitcher", suffix="_next", validate="1:1").sort("pitcher")
        frames[model] = common
        report["forward"] = paired(common)
        original = report["regression"]["candidate"]
        report["passes_calibration_and_rank"] = bool(
            original["calibrated"]
            and original["passes_signed_floor"]
            and all(
                report[str(y)]["candidate"]["calibrated"] and report[str(y)]["candidate"]["passes_rank"] for y in YEARS
            )
        )
        result[model] = report
    output.mkdir(parents=True, exist_ok=False)
    for name, frame in frames.items():
        frame.write_csv(output / f"{name}_returners.csv")
    (output / "review.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf8")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("downloads", "candidates", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--references", type=Path, default=ev.FIX)
    args = parser.parse_args()
    reports = review(args.downloads, args.candidates, args.references, args.output)
    raise SystemExit(0 if all(r["passes_calibration_and_rank"] for r in reports.values()) else 1)
