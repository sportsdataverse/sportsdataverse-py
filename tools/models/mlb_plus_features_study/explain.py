"""Why the shipped models miss their 2024 check: two counts on 2023, made after the result. Neither changes the verdict.

python -m tools.models.mlb_plus_features_study.explain WORK      # writes explain.json
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

from tools.models.mlb_plus_features_study import study as s


def between(frame: pl.DataFrame, column: str) -> float:
    """Share of a column's variance that is between pitchers rather than within them."""
    total = frame.select(pl.col(column).cast(pl.Float64).var(ddof=0)).item()
    means = frame.select(pl.col(column).cast(pl.Float64).mean().over("pitcher").var(ddof=0)).item()
    return float(means / total)


def mean_check_chance(frame: pl.DataFrame, scores: np.ndarray) -> dict[str, float]:
    """How often 15 busy pitchers (2,000 pitches or more) average within 0.5 of 100, and how far their means spread."""
    totals = frame.select("pitcher", pl.Series("plus", scores)).group_by("pitcher").agg(pl.len(), pl.col("plus").sum())
    busy = totals.filter(pl.col("len") >= 2000).sort("pitcher")
    pitches, plus = busy["len"].to_numpy(), busy["plus"].to_numpy()
    rng = np.random.default_rng(s.SEED)
    draws = [rng.choice(len(busy), 15, replace=False) for _ in range(s.DRAWS)]
    means = np.array([plus[d].sum() / pitches[d].sum() for d in draws])
    return {"passes": float(np.mean(np.abs(means - 100) <= 0.5)), "mean": float(means.mean()), "sd": float(means.std())}


def main(work: Path) -> None:
    choice = json.loads((s.HERE / "selection.json").read_bytes())
    season = s.load(work, [s.TUNE], drop=s.gate_pitchers())
    out: dict[str, Any] = {}
    for model in s.MODELS:
        frame = s.usable(season, model)
        new = xgb.Booster({"nthread": s.THREADS})
        new.load_model(work / f"boosters/{model}_new.ubj")
        scale = (choice[model]["centre"], choice[model]["spread"])
        sides = {
            "new": s.plus(new, frame, s.NEW[model], *scale),
            "shipped": s.plus(s.shipped(model), frame, s.OLD[model], *s.SCALE[model]),
        }
        out[model] = {
            "between_pitchers": {c: between(frame, c) for c in dict.fromkeys([*s.OLD[model], *s.NEW[model]])},
            "mean_check": {side: mean_check_chance(frame, scores) for side, scores in sides.items()},
        }
    text = json.dumps(out, indent=2, allow_nan=False) + "\n"
    (s.HERE / "explain.json").write_text(text, encoding="utf8")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
