"""The second-generation shot model's inputs and scorer, on four real games.

``xg_v2_models`` was trained by the real trainer on real seasons with few trees (its ``--quick`` run), so it exercises
the scorer without carrying the full boosters. How good the full models are is measured in ``fastRhockey-nhl-data``.
"""

from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl import (
    SHOT_FEATURES,
    SHOT_OUTCOMES,
    load_shot_quality_models,
    nhl_shot_features,
    nhl_shot_quality,
    nhl_shot_value,
)

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
MODELS = FIX / "xg_v2_models"
SHOTS = ["SHOT", "MISSED_SHOT", "GOAL"]
CHANCES = ["xg", *(f"x_{o}" for o in SHOT_OUTCOMES)]


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_pbp.parquet")


@pytest.fixture(scope="module")
def players() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_players.parquet")


@pytest.fixture(scope="module")
def features(pbp: pl.DataFrame, players: pl.DataFrame) -> pl.DataFrame:
    return nhl_shot_features(pbp, players)


@pytest.fixture(scope="module")
def scored(pbp: pl.DataFrame, players: pl.DataFrame) -> pl.DataFrame:
    return nhl_shot_quality(pbp, players, model_dir=MODELS)


def _row(frame: pl.DataFrame, game_id: int, event_id: int) -> dict:
    return frame.filter((pl.col("game_id") == game_id) & (pl.col("event_id") == event_id)).row(0, named=True)


def _alone(pbp: pl.DataFrame) -> pl.DataFrame:
    return pbp.filter(pl.col("event_type").is_in(SHOTS) & (pl.col("home_skaters") + pl.col("away_skaters") == 1))


def test_one_row_per_unblocked_shot_and_no_penalty_shots(pbp: pl.DataFrame, features: pl.DataFrame) -> None:
    keys = ["game_id", "event_id"]
    want = pbp.filter(pl.col("event_type").is_in(SHOTS)).join(_alone(pbp), on=keys, how="anti")
    assert features.select(keys).equals(want.select(keys))
    assert features.height == 390
    assert features.columns == [*keys, "season_end", *SHOT_FEATURES]
    assert set(features["season_end"]) == {2015, 2026}


def test_a_rebound_from_the_slot(features: pl.DataFrame) -> None:
    # Seattle (home, power play) at 2866: a deflection from (81, -3), one second after a tip from (83, 2)
    r = _row(features, 2025020528, 630)
    assert r["distance"] == pytest.approx(math.hypot(8, 3))
    assert r["angle"] == pytest.approx(math.degrees(math.atan2(3, 8)))
    assert r["distance_from_last"] == r["puck_speed"] == pytest.approx(math.hypot(2, 5))
    # seen from the net the puck went from one side to the other
    assert r["angle_change"] == pytest.approx(math.degrees(math.atan2(3, 8)) + math.degrees(math.atan2(2, 6)))
    assert (r["last_x_attack"], r["last_y_side"], r["y_abs"]) == (83, -2, 3)
    assert (r["skaters_for"], r["skaters_against"]) == (5, 4)
    assert (r["own_rebound"], r["last_shot"], r["last_same_team"], r["type_deflect"], r["off_rush"]) == (1, 1, 1, 1, 0)
    # a right shot from the right of the net, attacking x = 89, is on the shooting side: negative
    assert (r["shooter_is_defence"], r["shooter_shoots_right"], r["y_off_wing"]) == (0, 1, -3)


def test_the_away_team_is_turned_to_attack_the_same_net(features: pl.DataFrame) -> None:
    # Gaborik, a left shot for the visitors, from (-84, -18): 14 seconds after the faceoff that opened the period
    r = _row(features, 2014020232, 209)
    assert (r["x_attack"], r["y_abs"], r["seconds_since_last"], r["last_faceoff"]) == (84, 18, 14, 1)
    assert r["distance"] == pytest.approx(math.hypot(5, 18))
    assert r["y_off_wing"] == -18


def test_line_changes_do_not_move_the_previous_play(pbp: pl.DataFrame, players: pl.DataFrame, features) -> None:
    plays = pbp.filter(~pl.col("event_type").is_in(["CHANGE", "DELAYED_PENALTY", "GOALIE_CHANGE"]))
    assert plays.height < pbp.height / 2
    assert nhl_shot_features(plays, players).equals(features)


def test_unknown_shooters_are_null_and_only_they_change(pbp: pl.DataFrame, features: pl.DataFrame) -> None:
    hand = ["shooter_is_defence", "shooter_shoots_right", "y_off_wing"]
    bare = nhl_shot_features(pbp)
    assert bare.select(hand).null_count().row(0) == (bare.height,) * 3
    assert bare.drop(hand).equals(features.drop(hand))


def test_every_shot_ends_somewhere(pbp: pl.DataFrame, scored: pl.DataFrame) -> None:
    assert scored.select(pbp.drop("xg").columns).equals(pbp.drop("xg"))
    live = pbp["period_type"] != "SHOOTOUT"
    shot = pbp["event_type"].is_in(SHOTS) & live
    total = scored.filter(shot).select(pl.sum_horizontal(CHANCES)).to_series()
    assert scored.filter(shot).select(CHANCES).null_count().sum_horizontal().item() == 0
    np.testing.assert_allclose(total, 1.0, atol=1e-9)
    # and nothing else has a chance, in any of the columns
    assert set(scored.select(CHANCES).null_count().row(0)) == {(~shot).sum()}


def test_penalty_shots_get_the_constant(pbp: pl.DataFrame, scored: pl.DataFrame) -> None:
    ps = load_shot_quality_models(MODELS)["ps"]
    in_play = _alone(pbp).filter(pl.col("period_type") != "SHOOTOUT")
    assert in_play["event_id"].to_list() == [103, 632, 405]
    for g, e in in_play.select("game_id", "event_id").iter_rows():
        r = _row(scored, g, e)
        assert (r["xg"], r["x_stopped"], r["x_rebound"], r["x_on_goal"]) == (ps, 1 - ps, 0, None)


def test_a_shot_without_a_location_gets_no_score(players: pl.DataFrame) -> None:
    # Three of the goals of game 2009020136 have no location in the feed; the models would take that as a sign of a goal.
    game = pl.read_parquet(FIX / "no_location_pbp.parquet")
    out = nhl_shot_quality(game, players, model_dir=MODELS)
    shots = out.filter(pl.col("event_type").is_in(SHOTS))
    unscored = shots.filter(pl.col("xg").is_null())
    assert unscored.select("event_id", "event_type").rows() == [(418, "GOAL"), (476, "GOAL"), (521, "GOAL")]
    assert unscored.select(*CHANCES, "x_on_goal").null_count().row(0) == (3,) * 7
    assert shots.height == 57 and shots["xg"].count() == 54
    # the shot is still a play: the inputs keep it, and one that follows it still sees it
    assert nhl_shot_features(game, players).height == 57
    # half a location is no location
    half = game.with_columns(y_fixed=pl.when(pl.col("event_id") == 418).then(5).otherwise("y_fixed").cast(pl.Int64))
    assert nhl_shot_quality(half, players, model_dir=MODELS).equals(out.with_columns(y_fixed=half["y_fixed"]))
    v = nhl_shot_value(out, xg_scored=True).filter("is_unblocked")
    assert v["xg"].null_count() == 3 and v["created_xg"].is_finite().sum() >= 54


def test_the_two_eras_use_their_own_models(pbp: pl.DataFrame, players: pl.DataFrame, scored: pl.DataFrame) -> None:
    import xgboost as xgb

    from sportsdataverse.nhl.nhl_shot_quality import shot_feature_matrix

    models = load_shot_quality_models(MODELS)
    for game, era in ((2014020232, "early"), (2025020384, "recent")):
        f = nhl_shot_features(pbp.filter(pl.col("game_id") == game), players)
        x, names = shot_feature_matrix(f)
        want = models[("goal", era)].predict(xgb.DMatrix(x, feature_names=names))
        got = f.select("game_id", "event_id").join(scored, on=["game_id", "event_id"], how="left")["xg"]
        np.testing.assert_allclose(got, want, rtol=1e-6)


def test_more_dangerous_shots_get_more(scored: pl.DataFrame, features: pl.DataFrame) -> None:
    j = features.join(scored.select("game_id", "event_id", "xg", "x_on_goal"), on=["game_id", "event_id"])
    net, open_net = j.filter(pl.col("is_empty_net") == 0), j.filter(pl.col("is_empty_net") == 1)
    near, far = net.filter(pl.col("distance") < 15)["xg"].mean(), net.filter(pl.col("distance") > 50)["xg"].mean()
    assert near > 3 * far
    assert open_net["xg"].mean() > net["xg"].mean()


def test_scores_flow_into_shot_value(scored: pl.DataFrame) -> None:
    v = nhl_shot_value(scored, xg_scored=True).filter("is_unblocked")
    assert v.select("xg", "flurry_id", "created_xg", "x_on_goal").null_count().row(0) == (0, 0, 0, 3)
    assert v["flurry_adjusted_xg"].sum() < v["xg"].sum()


def test_wrong_input_says_what_is_missing(pbp: pl.DataFrame, players: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="secondary_type"):
        nhl_shot_features(pbp.drop("secondary_type"))
    with pytest.raises(ValueError, match="shoots_catches"):
        nhl_shot_features(pbp, players.drop("shoots_catches"))
    nothing = nhl_shot_quality(pbp.clear())
    assert nothing.height == 0 and nothing.schema["x_rebound"] == pl.Float64


def test_missing_roster_labels_keep_observed_shooter_features(pbp, players, features):
    blanks = players.with_columns(position_code=pl.lit(" "), shoots_catches=pl.lit(""))
    assert nhl_shot_features(pbp, pl.concat([players, blanks])).equals(features)
    unknown = players.with_columns(position_code=pl.lit(None), shoots_catches=pl.lit(None))
    assert nhl_shot_features(pbp, unknown).equals(nhl_shot_features(pbp))
