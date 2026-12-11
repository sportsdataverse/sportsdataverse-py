"""Offline checks on ``tools/models/nfl_prediction/fit_pregame.py``: lineage, leakage and the fit itself."""

import importlib.util
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl.nfl_prediction_constants import get_constants

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "models" / "nfl_prediction" / "fit_pregame.py"


@pytest.fixture(scope="module")
def fp():
    spec = importlib.util.spec_from_file_location("fit_pregame", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_reproduces_nfl_constants_from_committed_fixtures(fp):
    """The script re-derives every NFL_CONSTANTS['modern'] value (the fit whose script was lost)."""
    lost = fp.reproduce_lost_fit()
    cfg = get_constants("modern")
    for k, v in lost.items():
        assert round(v, 4) == getattr(cfg, k), k


def test_fit_constants_recovers_known_coefficients(fp):
    rng = np.random.default_rng(0)
    n = 40000  # HFA standard error about 0.1
    diff, home = rng.normal(0, 0.15, n), rng.integers(0, 2, n).astype(float)
    margin = 22.0 * diff + 2.5 * home + rng.normal(0, 13.0, n)
    c = fp.fit_constants(pl.DataFrame({"diff": diff, "home": home, "margin": margin}), totals=False)
    assert c["points_per_net"] == pytest.approx(22.0, abs=1.5)
    assert c["hfa"] == pytest.approx(2.5, abs=0.6)
    assert c["margin_sd"] == pytest.approx(13.0, abs=0.4)


@pytest.mark.parametrize("window", [None, 5])
def test_train_seasons_are_strictly_earlier(fp, window):
    for test in range(2011, 2026):
        seasons = fp.train_seasons(test, 2006, window)
        assert seasons and max(seasons) == test - 1 and min(seasons) >= 2006
        if window:
            assert len(seasons) <= window


def _games(seasons):
    rng = np.random.default_rng(1)
    rows = [
        {"season": s, "week": w, "diff": float(rng.normal(0, 0.15)), "home": 1.0}
        for s in seasons
        for w in range(3, 19)
        for _ in range(8)
    ]
    df = pl.DataFrame(rows)
    return df.with_columns(
        margin=20 * pl.col("diff") + 2.0 + pl.Series(rng.normal(0, 13, df.height)),
        spread_line=pl.lit(None, dtype=pl.Float64),
    )


def test_walk_forward_never_sees_the_test_or_later_seasons(fp):
    """Changing a later season's results leaves every earlier season's walk-forward prediction unchanged."""
    df = _games(range(2006, 2013))
    base = fp.walk_forward(df, [2010, 2011], 2006, None, totals=False)
    shocked = df.with_columns(
        margin=pl.when(pl.col("season") >= 2011).then(pl.col("margin") + 50).otherwise(pl.col("margin"))
    )
    again = fp.walk_forward(shocked, [2010, 2011], 2006, None, totals=False)
    a, b = base.filter(pl.col("season") == 2010), again.filter(pl.col("season") == 2010)
    assert np.allclose(a["pred_margin"].to_numpy(), b["pred_margin"].to_numpy())
    # 2011's own results do not move 2011's constants either
    assert base.filter(pl.col("season") == 2011)["hfa"][0] == again.filter(pl.col("season") == 2011)["hfa"][0]


def test_attach_takes_only_ratings_built_before_the_game(fp):
    """A rating with cutoff c is built from weeks < c; a week-w game may use c <= w only, never a later one."""
    games = pl.DataFrame({"game_id": ["g"], "season": [2024], "week": [6], "home_team": ["A"], "away_team": ["B"]})
    ratings = pl.DataFrame(
        {
            "season": [2024] * 6,
            "cutoff": [5, 6, 7, 5, 6, 7],
            "team": ["A", "A", "A", "B", "B", "B"],
            "net": [0.1, 0.2, 99.0, -0.1, -0.2, -99.0],
        }
    )
    out = fp.attach(games, ratings)
    assert out["h_cutoff"][0] == 6 and out["a_cutoff"][0] == 6
    assert out["diff"][0] == pytest.approx(0.4)


def test_calibration_slope_is_one_on_calibrated_probabilities(fp):
    rng = np.random.default_rng(2)
    p = rng.uniform(0.05, 0.95, 20000)
    y = (rng.uniform(size=p.size) < p).astype(float)
    a, b = fp.calibration_slope(y, p)
    assert b == pytest.approx(1.0, abs=0.08) and a == pytest.approx(0.0, abs=0.06)
