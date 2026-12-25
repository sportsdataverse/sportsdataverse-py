"""Fit the starting-goalie model (``sportsdataverse/nhl/models/nhl_starting_goalie.ubj``).

Boosted trees on a softmax over a team's candidate goalies, from the goalie boxscores and schedules of 2010-11 on. The
gate fits the seasons before ``--holdout`` and scores the rest, on the team-games whose starter is among the
candidates. It must beat the share of the team's last ten starts by more than two standard errors (clustered by
game) both in log loss and in how often the likeliest goalie started, or nothing is written. The booster it writes is
then fitted on every complete season. The number of rounds and the tree settings were chosen on 2021-22 to 2023-24
with the seasons before them, not on the holdout.

Usage (reads the ``nhl_goalie_boxscores`` and ``nhl_schedules`` releases, about two minutes)::

    uv run python tools/models/nhl_prediction/fit_starting_goalies.py --through 2027 --holdout 2025
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path

import numpy as np
import polars as pl
import xgboost as xgb

from sportsdataverse.nhl.nhl_loaders import load_nhl_goalie_boxscores, load_nhl_schedule
from sportsdataverse.nhl.nhl_starting_goalies import (
    FEATURE_NAMES,
    FIRST_SEASON,
    HISTORY_SEASONS,
    choice_probabilities,
    starter_inputs,
    team_game_codes,
)

# the CR1 SE of tools/models/lifecycle/retire.py: tools/models is not a package
_spec = importlib.util.spec_from_file_location(
    "lifecycle_retire", Path(__file__).parents[1] / "lifecycle" / "retire.py"
)
assert _spec is not None and _spec.loader is not None
retire = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(retire)

MODEL = Path(__file__).parents[3] / "sportsdataverse" / "nhl" / "models" / "nhl_starting_goalie.ubj"
ROUNDS = 400
PARAMS = {
    "tree_method": "hist",
    "max_depth": 5,
    "eta": 0.05,
    "min_child_weight": 20,
    "reg_lambda": 5,
    "subsample": 0.8,
    "colsample_bytree": 0.6,
    "base_score": 0.0,
    "seed": 0,
    "nthread": 2,
}


def with_a_starter(inputs: pl.DataFrame) -> pl.DataFrame:
    """The team-games whose starter is among the candidates, one code each in ``_g``."""
    kept = inputs.filter(pl.col("started").any().over("game_id", "team"))
    return kept.with_columns(pl.Series("_g", team_game_codes(kept)))


def train(rows: pl.DataFrame) -> xgb.Booster:
    group, started = rows["_g"].to_numpy(), rows["started"].cast(pl.Float64).to_numpy()

    def softmax(margin: np.ndarray, _: xgb.DMatrix) -> tuple[np.ndarray, np.ndarray]:
        p = choice_probabilities(margin.astype(np.float64), group)
        return p - started, np.maximum(p * (1 - p), 1e-6)

    data = xgb.DMatrix(rows.select(FEATURE_NAMES).to_numpy(), started, feature_names=list(FEATURE_NAMES))
    return xgb.train(PARAMS, data, ROUNDS, obj=softmax)


def score(rows: pl.DataFrame, chance: np.ndarray) -> pl.DataFrame:
    """Per team-game: the log loss, and whether the likeliest goalie started."""
    return (
        rows.with_columns(p=pl.Series(chance))
        .sort("_g", "p", "recent_share", "player_id", descending=[False, True, True, False])
        .group_by("_g", maintain_order=True)
        .agg(
            pl.col("season", "game_id", "playoffs", "played_yesterday").first(),
            loss=-pl.col("p").filter("started").first().log(),
            right=pl.col("started").first().cast(pl.Float64),
        )
    )


def gate(rows: pl.DataFrame, holdout: int) -> dict[str, float] | None:
    """Fit the seasons before ``holdout``, score the others; the metrics, or None when the baseline is not beaten."""
    test = with_a_starter(rows.filter(pl.col("season") >= holdout))
    model = train(with_a_starter(rows.filter(pl.col("season") < holdout)))
    matrix = xgb.DMatrix(test.select(FEATURE_NAMES).to_numpy(), feature_names=list(FEATURE_NAMES))
    group = test["_g"].to_numpy()
    ours = score(test, choice_probabilities(model.predict(matrix, output_margin=True).astype(np.float64), group))
    share = (test["s10"] + 0.05).to_numpy()
    base = score(test, share / np.bincount(group, share)[group])

    better = True
    for name, sign in (("loss", 1.0), ("right", -1.0)):
        gain = (sign * (ours[name] - base[name])).to_numpy()
        se = retire.cr1_se(gain, ours["game_id"].to_numpy())
        print(
            f"{name}: {ours[name].mean():.4f}, last ten starts {base[name].mean():.4f}, gain {-gain.mean():.4f} (se {se:.4f})"
        )
        better &= bool(gain.mean() + 2 * se < 0)
    for name, part in (
        *((str(y), pl.col("season") == y) for y in sorted(ours["season"].unique())),
        ("playoffs", pl.col("playoffs") == 1),
        ("second night", pl.col("played_yesterday") == 1),
    ):
        a, b = ours.filter(part), base.filter(part)
        if a.height:
            print(f"  {name}: {a.height} team-games, right {a['right'].mean():.3f} against {b['right'].mean():.3f}")
    named = rows.filter(pl.col("season") >= holdout).select(pl.struct("game_id", "team").n_unique()).item()
    print(f"{ours.height} of {named} team-games had the starter among the candidates")
    if not better:
        return None
    return {
        "holdout_team_games": ours.height,
        "holdout_starter_a_candidate": round(ours.height / named, 4),
        "holdout_right": round(ours["right"].mean(), 4),
        "holdout_right_last_ten": round(base["right"].mean(), 4),
        "holdout_log_loss": round(ours["loss"].mean(), 4),
        "holdout_log_loss_last_ten": round(base["loss"].mean(), 4),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--through", type=int, required=True, help="last season to score")
    parser.add_argument("--holdout", type=int, required=True, help="first season the gate scores")
    parser.add_argument("--ship-through", type=int, help="last season the shipped booster is fitted on (last complete)")
    args = parser.parse_args()
    ship = args.ship_through or args.through - 1

    box = {y: load_nhl_goalie_boxscores([y]) for y in range(FIRST_SEASON - 1, args.through + 1)}
    parts = []
    for season in range(FIRST_SEASON, args.through + 1):
        known = [box[y] for y in range(max(season - HISTORY_SEASONS, FIRST_SEASON - 1), season + 1)]
        parts.append(
            starter_inputs(
                pl.concat(known, how="diagonal_relaxed"), load_nhl_schedule([season]), season, upcoming=False
            )
        )
    rows = pl.concat(parts)
    metrics = gate(rows, args.holdout)
    if metrics is None:
        raise SystemExit("not better than the last ten starts: nothing written")
    model = train(with_a_starter(rows.filter(pl.col("season") <= ship)))
    model.save_model(MODEL)
    card = {
        "model_type": "nhl_starting_goalie",
        "features": list(FEATURE_NAMES),
        "num_boost_round": model.num_boosted_rounds(),
        "sha256": hashlib.sha256(MODEL.read_bytes()).hexdigest(),
        "training_seasons": [FIRST_SEASON, ship],
        "gate_training_seasons": [FIRST_SEASON, args.holdout - 1],
        "gate_holdout_seasons": [args.holdout, args.through],
        **metrics,
        "fitting_script": "tools/models/nhl_prediction/fit_starting_goalies.py",
        "source": "The gate fits the earlier seasons and scores the holdout; the shipped booster is refitted through "
        "the last complete season",
    }
    MODEL.with_suffix(".card.json").write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(MODEL, MODEL.stat().st_size, "bytes")


if __name__ == "__main__":
    main()
