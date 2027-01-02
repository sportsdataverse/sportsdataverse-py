"""Fit the transfer projection (model 4 of the spine): the player's own part and his new team's level.

``box_bpm`` is the team's level (adjusted efficiency over five) plus what the player adds to his teammates, so the
projection has two targets: the two parts of a player's ``box_bpm`` the season after a move. Both are ridges on his
own part and his old team's level the season before, and on the new team's net efficiency that same season. Nothing
comes from the season being projected.

The rule was fixed before any season was scored (2027-01-02). Fit on moves into :data:`TRAIN` (2021 left out). One
penalty for both parts, the value on :data:`GRID` with the least squared error of their sum when each season is
left out in turn. Score on moves into :data:`SCORE`, absolute error, destination teams resampled: ship only if the
sum beats the projection in use and the new team alone, and the own part beats a ridge on last season's own part
alone, each with its 95% interval below 0 and in 3 of the 4 seasons. All three passed in both leagues.

Reads the committed moves (``capture_transfer_moves`` rebuilds them), so it reruns offline:
``python -m tools.models.mbb_player_value.fit_transfer OUTPUT`` (PRED_LEAGUE=womens for WBB).
"""

from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_player_value_constants import get_player_value_constants, ridge_fit, spearman_corr

from tools.models.mbb_player_value.candidate import save_artifact

FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures"
MIN_MINUTES = 150.0
TRAIN = {"mens": (2015, 2016, 2017, 2018, 2019, 2020, 2022), "womens": (2018, 2019, 2020, 2022)}
SCORE = (2023, 2024, 2025, 2026)
FEATURES = ["pre_own_bpm", "pre_team_bpm", "to_team_net"]
TARGETS = ["post_own_bpm", "post_team_bpm"]
GRID = np.geomspace(0.1, 1e4, 16)
#: The projection in use until 2027-01-02: ``a + b * pre_box_bpm``, fitted on moves into 2026.
PREVIOUS = {"mens": (0.6483895732695879, 0.7092115150552311), "womens": (1.1727165505444832, 0.7110292228457439)}


def load_moves(league: str) -> tuple[pl.DataFrame, float]:
    """The committed moves with ``to_team_net``, and the value a new team without a rating gets.

    That value is the 10th percentile of the rated teams in the seasons before the training moves: a team with no
    rating the season before is new to Division I.
    """
    folder = FIXTURES / f"{get_player_value_constants(league).bundle_prefix}_player_value"
    net = pl.read_parquet(folder / "transfer_team_net.parquet")
    before = net.filter(pl.col("season").is_in([s - 1 for s in TRAIN[league]]))
    fill = float(before["team_net"].quantile(0.1, "linear"))  # type: ignore[arg-type]
    moves = pl.read_parquet(folder / "transfer_moves.parquet").join(
        net.rename({"season": "from_season", "team_id": "to_team_id", "team_net": "to_team_net"}),
        on=["from_season", "to_team_id"],
        how="left",
        validate="m:1",
        maintain_order="left",
    )
    return moves.with_columns(pl.col("to_team_net").fill_null(fill)), fill


def _design(x: np.ndarray) -> np.ndarray:
    return np.hstack([np.ones((len(x), 1)), x])


def fit_parts(train: pl.DataFrame, features: list[str], targets: list[str]) -> tuple[list[np.ndarray], float]:
    """One ridge per target with a shared penalty. Returns each one's coefficients (intercept first) and the penalty.

    Args:
        train: Training moves from :func:`load_moves`.
        features: Input columns, standardized for the fit; the coefficients returned are on the raw scale.
        targets: Columns that add up to the value the penalty is chosen on.

    Returns:
        The coefficients, in the order of ``targets``, and the penalty.

    Example:
        Quick start::

            moves, _ = load_moves("mens")
            fit_parts(moves.filter(pl.col("to_season") <= 2022), FEATURES, TARGETS)
    """
    raw, y = train.select(features).to_numpy(), train.select(targets).to_numpy()
    season = train["to_season"].to_numpy()
    mean, sd = raw.mean(0), raw.std(0)
    x = (raw - mean) / sd

    def left_out_error(lam: float) -> float:
        errors = []
        for s in np.unique(season):
            out = season == s
            total = sum(_design(x[out]) @ ridge_fit(x[~out], y[~out, k], lam) for k in range(len(targets)))
            errors.append(float(np.mean((total - y[out].sum(1)) ** 2)))
        return float(np.mean(errors))

    lam = float(GRID[int(np.argmin([left_out_error(v) for v in GRID]))])
    coefs = []
    for k in range(len(targets)):
        b = ridge_fit(x, y[:, k], lam)
        coefs.append(np.r_[b[0] - float((b[1:] / sd * mean).sum()), b[1:] / sd])
    return coefs, lam


def compare(moves: pl.DataFrame, a: np.ndarray, b: np.ndarray, draws: int = 4000) -> dict[str, object]:
    """Mean absolute errors ``a`` and ``b``, their difference, its 95% interval and the difference by season.

    Destination teams are resampled, a team's moves in every season together. Below 0 means ``a`` is better.
    """
    _, team = np.unique(moves["to_team_id"].to_numpy(), return_inverse=True)
    n, d = np.bincount(team), np.bincount(team, a - b)
    i = np.random.default_rng(0).integers(0, len(n), (draws, len(n)))
    season = moves["to_season"].to_numpy()
    by_season = {str(s): float((a - b)[season == s].mean()) for s in SCORE}
    interval = np.percentile(d[i].sum(1) / n[i].sum(1), [2.5, 97.5]).tolist()
    return {
        "mae": float(a.mean()),
        "mae_other": float(b.mean()),
        "difference": float((a - b).mean()),
        "interval_95": interval,
        "by_season": by_season,
        "passes": interval[1] < 0 and sum(v < 0 for v in by_season.values()) >= 3,
    }


def score(moves: pl.DataFrame, league: str) -> dict[str, object]:
    """The three tests of the rule on the moves into :data:`SCORE`, and the rank correlation of each part."""
    train = moves.filter(pl.col("to_season").is_in(TRAIN[league]))
    held = moves.filter(pl.col("to_season").is_in(SCORE))

    def predict(features: list[str], targets: list[str]) -> list[np.ndarray]:
        x = _design(held.select(features).to_numpy())
        return [x @ b for b in fit_parts(train, features, targets)[0]]

    own, team = predict(FEATURES, TARGETS)
    real_own, real_team = (held[c].to_numpy() for c in TARGETS)
    real = real_own + real_team
    total = moves.with_columns(pl.sum_horizontal(TARGETS).alias("post_box_bpm"))
    train, held = (total.filter(pl.col("to_season").is_in(s)) for s in (TRAIN[league], SCORE))
    (team_alone,) = predict(["to_team_net"], ["post_box_bpm"])
    (own_alone,) = predict(["pre_own_bpm"], ["post_own_bpm"])
    a, b = PREVIOUS[league]
    before = a + b * (held["pre_own_bpm"] + held["pre_team_bpm"]).to_numpy()
    return {
        "n_train": train.height,
        "n": held.height,
        "total_vs_previous": compare(held, abs(own + team - real), abs(before - real)),
        "total_vs_new_team_alone": compare(held, abs(own + team - real), abs(team_alone - real)),
        "own_vs_last_own_alone": compare(held, abs(own - real_own), abs(own_alone - real_own)),
        "spearman": {
            "own": spearman_corr(own, real_own),
            "team": spearman_corr(team, real_team),
            "total": spearman_corr(own + team, real),
        },
    }


def main() -> None:
    league = os.environ.get("PRED_LEAGUE", "mens")
    moves, fill = load_moves(league)
    (own, team), lam = fit_parts(moves.filter(pl.col("to_season").is_in(TRAIN[league])), FEATURES, TARGETS)
    prefix = get_player_value_constants(league).bundle_prefix
    save_artifact(
        f"{prefix}_transfer",
        {
            "league": league,
            "feature_cols": FEATURES,
            "coef_own": own.tolist(),
            "coef_team": team.tolist(),
            "to_team_net_fill": fill,
            "lambda": lam,
            "min_minutes": MIN_MINUTES,
            "train_to_seasons": list(TRAIN[league]),
            "holdout": {"to_seasons": list(SCORE), **score(moves, league)},
            "provenance": {
                "script": "tools/models/mbb_player_value/fit_transfer.py",
                "fitted": "2027-01-02",
                "inputs": f"tests/fixtures/{prefix}_player_value/transfer_{{moves,team_net}}.parquet",
            },
        },
    )
    print(f"wrote {prefix}_transfer.json")


if __name__ == "__main__":
    main()
