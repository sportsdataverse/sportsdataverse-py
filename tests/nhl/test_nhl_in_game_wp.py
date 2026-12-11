"""Tests for :func:`nhl_in_game_win_prob` (artifact loader + scorer)."""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nhl.nhl_market import _wp_design, in_game_features, nhl_in_game_win_prob


def _play(
    home_score,
    away_score,
    sec_remaining,
    home_skaters=5,
    away_skaters=5,
    home_goalie_in=1,
    away_goalie_in=1,
    period=None,
):
    if period is None:
        period = 1 if sec_remaining > 2400 else 2 if sec_remaining > 1200 else 3
    return {
        "game_id": 1,
        "period": period,
        "home_score": home_score,
        "away_score": away_score,
        "game_seconds_remaining": sec_remaining,
        "home_skaters": home_skaters,
        "away_skaters": away_skaters,
        "home_goalie_in": home_goalie_in,
        "away_goalie_in": away_goalie_in,
    }


def _wp(*plays, pregame=0.5):
    return nhl_in_game_win_prob(pl.DataFrame(list(plays)), pregame_home_prob=pregame)["home_win_prob"].to_list()


def test_large_late_home_lead_near_one():
    assert _wp(_play(5, 0, 30))[0] > 0.99


def test_opening_faceoff_near_pregame_prob():
    pregame_p = 0.62
    assert abs(_wp(_play(0, 0, 3600), pregame=pregame_p)[0] - pregame_p) < 0.05


def test_a_one_goal_lead_is_worth_more_as_the_clock_runs_down():
    # the 2026-11-13 model had no score x time term: a lead counted the same at any time
    early, mid, late, last = _wp(_play(1, 0, 3500), _play(1, 0, 1800), _play(1, 0, 600), _play(1, 0, 30))
    assert 0.5 < early < mid < late < last
    assert last > 0.9


def test_a_trailing_away_team_pulling_its_goalie_lowers_home_win_prob():
    # Pulling the goalie helps the team that pulls. In 2022-2026 with the home team up one and 60-90 s
    # left, home won 0.935 of plays with the away goalie pulled and 0.944 with it in (2,172 / 392 plays),
    # and the same gap holds in every 30 s bucket of the last two minutes. (The 2026-11-13 model, with no
    # score x time term, had this the other way round.) The home-pull direction is left untested: its
    # coefficient nets out near zero against the extra skater.
    p_even, p_away_pulled = _wp(
        _play(4, 3, 60, home_skaters=5, away_skaters=5, away_goalie_in=1),
        _play(4, 3, 60, home_skaters=5, away_skaters=6, away_goalie_in=0),
    )
    assert p_away_pulled < p_even
    assert p_away_pulled > 0.9


def test_monotonic_in_score_diff():
    probs = _wp(*[_play(sd, 0, 600) for sd in range(0, 4)])
    assert probs == sorted(probs)


def test_an_overtime_goal_settles_the_game():
    # the OT clock restarts (here 1021 s left in a playoff OT): a goal still ends it
    home_scores, away_scores = _wp(_play(3, 2, 1021, period=4), _play(2, 3, 120, period=4))
    assert home_scores > 0.99
    assert away_scores < 0.01


def test_tied_overtime_and_shootout_stay_near_a_coin_flip():
    for p in _wp(_play(2, 2, 300, period=4, home_skaters=3, away_skaters=3), _play(2, 2, 0, period=5)):
        assert 0.4 < p < 0.65


def test_overtime_gives_the_pregame_favorite_its_edge_back():
    # at the end of a tied regulation the faded prior is worth nothing; overtime's own prior term
    # brings the favorite's edge back, so a 0.5 prior (logit 0) could not tell the two apart
    plays = (_play(1, 1, 0, period=3), _play(1, 1, 300, period=4, home_skaters=3, away_skaters=3))
    fav_end, fav_ot = _wp(*plays, pregame=0.62)
    dog_end, dog_ot = _wp(*plays, pregame=0.38)
    assert fav_end < fav_ot < 0.55 and dog_end > dog_ot > 0.45
    assert fav_end == pytest.approx(dog_end, abs=1e-12)


def test_null_state_scores_nan():
    out = _wp(_play(1, 0, 600), {**_play(1, 0, 600), "period": None})
    assert not math.isnan(out[0])
    assert math.isnan(out[1])


def test_a_nan_period_scores_nan_not_overtime():
    # polars sorts NaN above every number: unfilled, a NaN period read as overtime and settled a lead
    plays = pl.DataFrame([_play(1, 0, 100), _play(1, 0, 100)]).with_columns(
        pl.Series("period", [3.0, float("nan")]), pl.col("home_score").cast(pl.Float64)
    )
    out = nhl_in_game_win_prob(plays, pregame_home_prob=0.5)["home_win_prob"].to_list()
    assert 0.5 < out[0] < 1
    assert math.isnan(out[1])


def test_a_time_scaled_model_file_without_a_time_floor_raises():
    feats = in_game_features(pl.DataFrame([_play(1, 1, 0, period=4)]), 0.5)
    with pytest.raises(ValueError, match="time_floor_sec"):
        _wp_design(feats, {"features": ["score_diff_per_sqrt_time"]})


def test_return_as_pandas():
    out = nhl_in_game_win_prob(pl.DataFrame([_play(1, 0, 1000)]), pregame_home_prob=0.5, return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)


def test_empty_input_returns_documented_schema():
    empty = pl.DataFrame(
        schema={
            "game_id": pl.Int64,
            "period": pl.Int64,
            "home_score": pl.Int64,
            "away_score": pl.Int64,
            "game_seconds_remaining": pl.Int64,
            "home_skaters": pl.Int64,
            "away_skaters": pl.Int64,
            "home_goalie_in": pl.Int64,
            "away_goalie_in": pl.Int64,
        }
    )
    out = nhl_in_game_win_prob(empty, pregame_home_prob=0.5)
    assert out.height == 0
    assert out.columns == ["home_win_prob"]


def test_a_previous_form_model_file_still_scores():
    # the 2026-11-13 model (no time floor, raw-clock features) scores through the same design builder
    old = {
        "features": [
            "score_diff",
            "sqrt_sec_remaining",
            "strength_diff",
            "home_goalie_pulled",
            "away_goalie_pulled",
            "pregame_logit",
        ],
        "coef": [
            1.041939542832536,
            0.0014537238871545613,
            0.06495113818996276,
            -0.9015294614080716,
            0.888518488716318,
            0.8997459886687961,
        ],  # fmt: skip
        "intercept": 0.012366167060471061,
    }
    feats = in_game_features(pl.DataFrame([_play(1, 0, 600, home_skaters=5, away_skaters=4, away_goalie_in=0)]), 0.6)
    z = _wp_design(feats, old) @ np.asarray(old["coef"]) + old["intercept"]
    expected = 1.041939542832536 + 0.0014537238871545613 * math.sqrt(600) + 0.06495113818996276
    expected += 0.888518488716318 + 0.8997459886687961 * math.log(0.6 / 0.4) + 0.012366167060471061
    assert z[0] == pytest.approx(expected, abs=1e-12)


def test_a_model_file_with_an_unknown_feature_raises():
    feats = in_game_features(pl.DataFrame([_play(1, 0, 600)]), 0.5)
    with pytest.raises(ValueError, match="cannot build"):
        _wp_design(feats, {"features": ["score_diff", "rink_size"], "time_floor_sec": 120.0})
