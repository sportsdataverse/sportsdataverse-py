"""``tools/models/rapm_response_family/compare.py``: the split, the two predictors and the pass rule."""

import numpy as np
import polars as pl
import pytest
from scipy.sparse import csr_matrix

from tools.models.rapm_response_family import compare as c


def _design(n: int = 20_000) -> tuple[csr_matrix, np.ndarray]:
    rng = np.random.default_rng(1)
    x = (rng.random((n, 6)) < 0.05).astype(float)
    y = np.minimum(rng.poisson(0.6 + 0.8 * x[:, 0]), 3).astype(float)
    return csr_matrix(x), y


def test_folds_keep_a_game_whole() -> None:
    games = np.repeat(["a", "b", "c", "d", "e", "f"], 7)
    fold = c.game_folds(games, 3)
    assert all(len(set(fold[games == g])) == 1 for g in set(games))
    assert set(fold) == set(range(c.FOLDS))


def test_both_models_find_the_one_real_effect() -> None:
    x, y = _design()
    ridge, multi = c.ridge_predict(x, y, x, 1.0), c.multinomial_predict(x, y, x, 1.0)
    assert ridge.mean() == pytest.approx(y.mean())
    assert multi.mean() == pytest.approx(y.mean(), abs=1e-3)
    on = x.toarray()[:, 0] == 1
    want = y[on].mean() - y[~on].mean()
    assert ridge[on].mean() - ridge[~on].mean() == pytest.approx(want, abs=0.01)
    assert multi[on].mean() - multi[~on].mean() == pytest.approx(want, abs=0.01)
    # columns 0 to 2 are offense, 3 to 5 defense: the first player has the effect, on offense
    rating = c.multinomial_rating(x, y, 1.0)
    assert rating.argmax() == 0
    assert rating[0] == pytest.approx(100 * want, rel=0.1)


def test_margin_miss_is_first_team_minus_second() -> None:
    pred = pl.DataFrame({"game_id": ["g"] * 3, "offense_team_id": [1, 1, 2], "points": [2, 0, 3], "m": [1.0, 1.0, 1.0]})
    row = c.by_game(pred, ["m"]).row(0, named=True)
    assert row == {"game_id": "g", "n": 3, "se_m": 1 + 1 + 4, "margin_m": (1 - 1) - 2}


def _games(edge: float) -> pl.DataFrame:
    rng = np.random.default_rng(0)
    rows = []
    for s in c.SCORE_SEASONS:
        noise = rng.normal(0, 0.01, 200)
        base = {"season": [s] * 200, "n": [200] * 200, "se_mean": [201.0] * 200, "se_ridge": [200.0] * 200}
        margins = {"margin_ridge": [3.0] * 200, "margin_multinomial": [4.0] * 200}
        rows.append(pl.DataFrame(base | margins | {"se_multinomial": 200.0 - edge + noise}))
    return pl.concat(rows)


def test_pass_needs_the_size_as_well_as_the_sign() -> None:
    big, small, worse = (c.summarize(_games(e), draws=200) for e in (0.2, 0.02, -0.2))
    assert big["passed"] and big["share"] == pytest.approx(0.2, abs=0.01)
    assert big["seasons"][2005]["margin_rmse_ridge"] == 3.0
    assert small["checks"] == {"range_above_zero": True, "seasons_won": True, "worth_it": False}
    assert not small["passed"]
    assert worse["won"] == 0 and not any(worse["checks"].values())


def test_only_the_named_seasons_can_be_used() -> None:
    for season in (2004, 2014, 2005):
        with pytest.raises(ValueError, match="not a tuning season"):
            c.tune(season)
    for season in (2003, 2004, 2014):
        with pytest.raises(ValueError, match="not a scored season"):
            c.score(season)
