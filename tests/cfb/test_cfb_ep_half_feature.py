"""The EP half feature (cfbfastR-cfb-data ACC-2026-0311): every EP site feeds the booster what it asks for.

The bundled ``ep_model`` reads 8 features. A retrain with ``is_second_half`` (1 from the third period on)
reads 9. ``model_vars._ep_features_for`` lays the frame out from the booster's own ``feature_names``, so
the package scores either; these tests hold both sides of that contract.
"""

from functools import lru_cache

import numpy as np
import pandas as pd
import polars as pl
import pytest
import xgboost as xgb

from sportsdataverse.cfb import cfb_fourth_down, cfb_pbp
from sportsdataverse.cfb.model_vars import _ep_features_for, ep_final_names, ep_half_feature
from tests.cfb.test_cfb_whole_game_oracle import PATHS, _load

HALF_NAMES = [*ep_final_names, ep_half_feature]
_GAME = 401752746


def _x8(n: int = 6) -> pl.DataFrame:
    return pl.DataFrame({c: np.arange(n, dtype=np.float64) + i for i, c in enumerate(ep_final_names)})


def _half_booster() -> xgb.Booster:
    """A 9-feature, 7-class booster: only its feature contract matters here, not its fit."""
    rng = np.random.default_rng(311)
    X = pd.DataFrame(rng.random((70, len(HALF_NAMES))), columns=HALF_NAMES)
    X[ep_half_feature] = rng.integers(0, 2, 70)
    y = np.arange(70) % 7
    params = {"objective": "multi:softprob", "num_class": 7, "nthread": 1}
    return xgb.train(params, xgb.DMatrix(X, label=y), num_boost_round=2)


def test_shipped_booster_reads_eight_features_unchanged():
    assert list(cfb_pbp.ep_model.feature_names) == ep_final_names
    X = _x8()
    out = _ep_features_for(X, [1, 2, 3, 4, 5, None], cfb_pbp.ep_model.feature_names)
    assert out.columns == ep_final_names
    assert out.equals(X)
    assert _ep_features_for(X, [1] * 6, None) is X


@pytest.mark.parametrize("frame", ["polars", "pandas"])
def test_half_booster_gets_the_half_from_the_period(frame):
    X = _x8() if frame == "polars" else _x8().to_pandas()
    out = _ep_features_for(X, [1, 2, 3, 4, 5, None], HALF_NAMES)
    cols = out.columns if frame == "polars" else list(out.columns)
    assert list(cols) == HALF_NAMES
    half = np.asarray(out[ep_half_feature], dtype=float)
    np.testing.assert_array_equal(half[:5], [0.0, 0.0, 1.0, 1.0, 1.0])  # overtime (5) reads as the second half
    assert np.isnan(half[5])  # an unknown period stays missing, never a guessed half
    np.testing.assert_array_equal(
        np.asarray(out["TimeSecsRem"], dtype=float), np.asarray(X["TimeSecsRem"], dtype=float)
    )


def test_unknown_booster_feature_raises():
    with pytest.raises(ValueError, match="does not build"):
        _ep_features_for(_x8(), [1] * 6, [*ep_final_names, "era0"])


@lru_cache(maxsize=None)
def _shipped_plays() -> pl.DataFrame:
    proc = cfb_pbp.CFBPlayProcess(gameId=_GAME, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(PATHS[_GAME]))
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.whole_game
@pytest.mark.filterwarnings(
    r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)
def test_half_booster_scores_a_real_game(monkeypatch):
    """Swap a 9-feature booster into cfb_pbp: every EP call gets ``is_second_half`` == (period >= 3)."""
    shipped = _shipped_plays()  # scored by the bundled booster, before the swap
    calls = []
    real = _ep_features_for

    def spy(features, period, names):
        out = real(features, period, names)
        p = np.asarray(period, dtype=float)
        calls.append((list(out.columns), np.asarray(out[ep_half_feature], dtype=float), p))
        return out

    monkeypatch.setattr(cfb_pbp, "ep_model", _half_booster())
    monkeypatch.setattr(cfb_pbp, "_ep_features_for", spy)
    proc = cfb_pbp.CFBPlayProcess(gameId=_GAME, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(PATHS[_GAME]))
    proc.run_processing_pipeline()
    plays = proc.plays_frame
    # start (touchback and as-is), end and the penalty counterfactual, at least
    assert len(calls) == 5  # EP_start_touchback, EP_start, EP_end, the penalty counterfactual, qb_epa's re-spot
    for cols, half, p in calls:
        assert cols == HALF_NAMES
        np.testing.assert_array_equal(half, (p >= 3).astype(float))
    assert {0.0, 1.0} <= set(calls[0][1].tolist())  # the game has snaps in both halves
    # the sites pass the plays' own period, not some other column
    np.testing.assert_array_equal(calls[1][2], plays["period"].cast(pl.Float64).to_numpy())
    assert plays["EP_start"].is_finite().all()
    # the swapped booster really scored: its EP differs from the bundled booster's somewhere
    assert plays.height == shipped.height
    assert (plays["EP_start"] - shipped["EP_start"]).abs().max() > 0.01


def test_fourth_down_ep_feeds_the_half(monkeypatch):
    state = pd.DataFrame(
        {
            "TimeSecsRem": [100.0, 100.0],
            "yards_to_goal": [40.0, 40.0],
            "distance": [4.0, 4.0],
            "down": [4, 4],
            "pos_score_diff_start": [3.0, 3.0],
            "period": [2, 4],
        }
    )
    shipped = cfb_fourth_down._predict_ep(state)
    np.testing.assert_allclose(shipped[0], shipped[1])  # the 8-feature booster cannot tell Q2 from Q4

    seen = []

    class _Spy:
        def __init__(self, booster):
            self.booster = booster

        def predict(self, dm):
            seen.append(list(dm.feature_names))
            return self.booster.predict(dm)

    monkeypatch.setattr(cfb_fourth_down, "EP_FEATURES", HALF_NAMES)
    monkeypatch.setattr(cfb_fourth_down, "_ep_model", _Spy(_half_booster()))
    ep = cfb_fourth_down._predict_ep(state)
    assert seen == [HALF_NAMES]
    assert ep.shape == (2,)


def test_ep_card_and_booster_name_the_same_features():
    """Fourth down and the card calculators read the card, cfb_pbp the booster: a retrain must ship both."""
    from sportsdataverse.cfb.model_cards import card_features

    assert list(cfb_pbp.ep_model.feature_names) == card_features("ep_model")
    assert cfb_fourth_down.EP_FEATURES == card_features("ep_model")


def test_fourth_down_half_value_is_the_period(monkeypatch):
    seen = []
    real = cfb_fourth_down._ep_features_for

    def spy(features, period, names):
        out = real(features, period, names)
        seen.append((np.asarray(out[ep_half_feature], dtype=float), np.asarray(period, dtype=float)))
        return out

    state = pd.DataFrame(
        {
            "TimeSecsRem": [100.0] * 4,
            "yards_to_goal": [40.0] * 4,
            "distance": [4.0] * 4,
            "down": [4] * 4,
            "pos_score_diff_start": [3.0] * 4,
            "period": [1, 2, 3, 5],
        }
    )
    monkeypatch.setattr(cfb_fourth_down, "EP_FEATURES", HALF_NAMES)
    monkeypatch.setattr(cfb_fourth_down, "_ep_model", _half_booster())
    monkeypatch.setattr(cfb_fourth_down, "_ep_features_for", spy)
    cfb_fourth_down._predict_ep(state)
    ((half, period),) = seen
    np.testing.assert_array_equal(period, [1, 2, 3, 5])
    np.testing.assert_array_equal(half, [0.0, 0.0, 1.0, 1.0])


def _half_card(monkeypatch):
    """The 9-feature booster in cfb_pbp and a card that lists the half, as a promoted retrain would ship."""
    from sportsdataverse.cfb import model_calculators

    booster = _half_booster()
    real = model_calculators.card_features
    monkeypatch.setattr(cfb_pbp, "ep_model", booster)
    monkeypatch.setattr(model_calculators, "card_features", lambda m: HALF_NAMES if m == "ep_model" else real(m))
    return booster


def test_card_calculator_derives_the_half(monkeypatch):
    from sportsdataverse.cfb.model_calculators import calculate_expected_points, normalize_pbp_columns

    _half_card(monkeypatch)
    pbp = pl.DataFrame(
        {
            "start.TimeSecsRem": [100.0, 100.0, 100.0],
            "start.yardsToEndzone": [40.0, 40.0, 40.0],
            "start.distance": [4.0, 4.0, 4.0],
            "start.down": [1, 2, 3],
            "pos_score_diff_start": [0.0, 0.0, 0.0],
            "period": [2, 3, 6],
        }
    )
    assert normalize_pbp_columns(pbp, "ep_model")[ep_half_feature].to_list() == [0.0, 1.0, 1.0]
    out = calculate_expected_points(pbp)
    assert out.height == 3


def test_ncaa_ep_feeds_the_half(monkeypatch):
    from sportsdataverse.cfb import cfb_ncaa_ep_wp

    _half_card(monkeypatch)
    s = pl.DataFrame(
        {
            "_tsr": [100.0, 100.0],
            "_ytg": [40.0, 40.0],
            "_dist": [4.0, 4.0],
            "_down": [1, 1],
            "_psd": [0.0, 0.0],
            "period": [2, 4],
        }
    )
    feats = cfb_ncaa_ep_wp._ep_features(s)
    assert feats[ep_half_feature].to_list() == [0.0, 1.0]
    assert cfb_ncaa_ep_wp._ep(feats).shape == (2,)


def test_player_war_naive_wp_feeds_the_half(monkeypatch):
    import importlib

    cfb_player_war = importlib.import_module("sportsdataverse.cfb.cfb_player_war")

    seen = []
    real = _ep_features_for

    def spy(features, period, names):
        out = real(features, period, names)
        seen.append(list(out.columns))
        return out

    _half_card(monkeypatch)
    monkeypatch.setattr("sportsdataverse.cfb.model_vars._ep_features_for", spy)
    state = pl.DataFrame(
        {
            "r2k": [0, 1],
            "half_secs": [100, 100],
            "game_secs": [1000, 100],
            "score_diff": [0, 0],
            "down": [1, 1],
            "distance": [10, 10],
            "ytg": [75, 75],
            "home": [1, 0],
            "pos_to": [3, 3],
            "def_to": [3, 3],
            "period": [2, 4],
            "season": [2025, 2025],
        }
    )
    wp = cfb_player_war._naive_wp(state)
    assert seen == [HALF_NAMES]
    assert wp.shape == (2,)


def test_nullable_pandas_period_reads_as_missing():
    out = _ep_features_for(_x8(3).to_pandas(), pd.Series([2, pd.NA, 4], dtype="Int64"), HALF_NAMES)
    half = np.asarray(out[ep_half_feature], dtype=float)
    assert half[0] == 0.0 and np.isnan(half[1]) and half[2] == 1.0
