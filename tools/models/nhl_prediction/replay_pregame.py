"""Audit NHL #2125 from frozen inputs, with no downloads or model/fixture writes.

Run ``python -m tools.models.nhl_prediction.replay_pregame --output DIR`` from the
repository root. For the original opponent adjustment, see the replay instructions
in tests/fixtures/nhl_prediction/README.md. The inputs and seeds are identical.
"""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import platform
from dataclasses import asdict, replace
from pathlib import Path

import numpy as np
import polars as pl
import scipy

from tools.models.nhl_prediction import fit_pregame as f

FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "nhl_prediction"


def _inputs() -> tuple[pl.DataFrame, pl.DataFrame, float, float]:
    metadata = json.loads((FIXTURES / "pregame_inputs.json").read_bytes())

    def pinned(name: str) -> pl.DataFrame:
        path = FIXTURES / name
        if hashlib.sha256(path.read_bytes()).hexdigest() != metadata["fixture_sha256"][name]:
            raise ValueError(f"Pregame fixture changed: {name}")
        return pl.read_parquet(path)

    rates = pinned("team_xg_2023.parquet")
    labels = pinned("settled_scores_2023.parquet")
    schedule = rates.filter("is_home").select("game_id", "date", home_abbr=pl.col("team"), away_abbr=pl.col("opp_team"))
    schedule = schedule.join(labels, on="game_id", how="left", validate="1:1", maintain_order="left")
    if schedule.height != 1312 or labels.height != schedule.height or any(schedule.null_count().row(0)):
        raise ValueError("Expected one settled score per 2022-23 regular season game")
    xgf = [metadata["season_xgf"][str(year)] for year in f.AVG_XGF_SEASONS]
    if not np.isclose(xgf[0], rates["xgf"].mean(), atol=1e-12, rtol=0):
        raise ValueError("The 2023 EV rates differ from the pinned release")
    games = pinned("settled_totals_2024_2026.parquet")
    if sorted(games["season"].unique().to_list()) != list(f.SEED_SEASONS):
        raise ValueError("Unexpected total seed seasons")
    return rates, schedule, float(np.mean(xgf)), f.seed_mean(games)


def replay(output: Path) -> None:
    """Record both fits, including the full unrounded per-game inputs to each objective."""
    rates, schedule, avg_xgf, avg_total_goals = _inputs()
    # Settings immediately before ecdedd6440a. A second pass used the first
    # pass's rounded values, *not* its unrounded optimum or today's defaults.
    seed = replace(f.get_constants("nhl"), hfa=0.0298, margin_sd=0.5109, avg_xgf=2.00, shrink_k=15.0)
    output.mkdir(parents=True, exist_ok=True)
    passes = []
    for number in (1, 2):
        trace = f.walk(rates, schedule, seed)
        if trace.height != 1174 or trace["game_id"].n_unique() != 1174:
            raise ValueError("The 2023 walk did not cover the full 1,174-game panel")
        result = f.fit(trace, seed)
        trace.write_parquet(output / f"pass_{number}.parquet")
        passes.append(
            {
                "games": trace.height,
                "seed": {key: getattr(seed, key) for key in ("hfa", "margin_sd", "avg_xgf", "shrink_k")},
                "fit": asdict(result),
            }
        )
        seed = replace(seed, hfa=round(result.hfa, 4), margin_sd=round(result.margin_sd, 4), avg_xgf=round(avg_xgf, 2))
    report = {
        "input_manifest_sha256": hashlib.sha256((FIXTURES / "pregame_inputs.json").read_bytes()).hexdigest(),
        "runtime": {
            "python": platform.python_version(),
            "numpy": np.__version__,
            "polars": pl.__version__,
            "scipy": scipy.__version__,
            "ratings_sha256": hashlib.sha256(Path(inspect.getfile(f.adjust_rate_opponent)).read_bytes()).hexdigest(),
        },
        "avg_xgf": avg_xgf,
        "avg_total_goals": avg_total_goals,
        "passes": passes,
    }
    (output / "fit.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    replay(parser.parse_args().output)
