"""Wyscout SPADL, atomic SPADL and VAEP against socceraction's own output on the 2018 World Cup final."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.soccer import (
    SoccerVAEP,
    soccer_atomic_spadl,
    soccer_player_rating,
    soccer_wyscout_minutes,
    soccer_wyscout_spadl,
    vaep,
)
from sportsdataverse.soccer.xthreat import NotFittedError

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "wyscout"
GAME = "2058017"
OWN_GOAL = 17 * 60 + 40  # seconds, about: Mandzukic's, in the first half


@pytest.fixture(scope="module")
def events() -> list[dict[str, Any]]:
    return json.loads((FIXTURES / f"events_{GAME}.json").read_text())


@pytest.fixture(scope="module")
def actions(events: list[dict[str, Any]]) -> pl.DataFrame:
    return soccer_wyscout_spadl(events)


@pytest.fixture(scope="module")
def atomic(actions: pl.DataFrame) -> pl.DataFrame:
    return soccer_atomic_spadl(actions)


@pytest.fixture(scope="module")
def oracle() -> dict[str, pl.DataFrame]:
    return {k: pl.read_parquet(FIXTURES / f"{GAME}_{k}.parquet") for k in ("spadl", "atomic", "minutes")}


def _same(ours: pl.DataFrame, theirs: pl.DataFrame, columns: list[str]) -> None:
    assert ours.height == theirs.height
    for c in columns:
        a, b = ours[c], theirs[f"act_{c}"]
        if a.dtype == pl.Float64:
            np.testing.assert_allclose(a.to_numpy(), b.to_numpy(), atol=1e-9, err_msg=c)
        else:
            b = b.replace("0", None) if c == "player_id" else b.cast(a.dtype)
            assert a.to_list() == b.to_list(), c


# --- actions ----------------------------------------------------------------------------------------------------------
def test_the_actions_are_socceractions_own(actions: pl.DataFrame, oracle: dict[str, pl.DataFrame]) -> None:
    _same(actions, oracle["spadl"], actions.columns)
    scored = actions.filter(pl.col("type_name").str.starts_with("shot") & (pl.col("result_name") == "success"))
    assert (scored.height, (actions["result_name"] == "owngoal").sum()) == (5, 1)  # 4-2 with an own goal


def test_the_atomic_actions_are_socceractions_own(atomic: pl.DataFrame, oracle: dict[str, pl.DataFrame]) -> None:
    _same(atomic, oracle["atomic"], [c for c in atomic.columns if c != "original_event_id"])
    assert atomic["type_name"].is_in(["goal", "owngoal"]).sum() == 6


def test_two_matches_in_one_frame_are_the_two_alone(events: list[dict[str, Any]], actions: pl.DataFrame) -> None:
    second = [{**e, "matchId": 1} for e in events]
    mixed = [e for pair in zip(events, second) for e in pair]
    both = soccer_wyscout_spadl(mixed)
    assert both.filter(pl.col("game_id") == GAME).equals(actions)
    alone = soccer_wyscout_spadl(second)
    assert both.filter(pl.col("game_id") == "1").equals(alone)
    halves = soccer_atomic_spadl(both).partition_by("game_id", as_dict=True)
    assert halves[(GAME,)].equals(soccer_atomic_spadl(actions)) and halves[("1",)].equals(soccer_atomic_spadl(alone))


def test_no_events_give_an_empty_frame(actions: pl.DataFrame) -> None:
    empty = soccer_wyscout_spadl([])
    assert empty.is_empty() and empty.schema == actions.schema
    assert soccer_atomic_spadl(empty).is_empty()
    assert isinstance(soccer_wyscout_spadl([], return_as_pandas=True), pd.DataFrame)


def test_the_minutes_are_socceractions_own(actions: pl.DataFrame, oracle: dict[str, pl.DataFrame]) -> None:
    matches = json.loads((FIXTURES / f"matches_{GAME}.json").read_text())
    ours = soccer_wyscout_minutes(matches, actions)
    theirs = oracle["minutes"].select(
        pl.col("team_id", "player_id").cast(pl.Utf8), "is_starter", pl.col("minutes_played").cast(pl.Int64)
    )
    assert ours.drop("game_id").sort("player_id").equals(theirs.sort("player_id"))
    assert ours["is_starter"].sum() == 22 and ours.height == 27  # five substitutes


def test_a_player_sent_off_stops_there(actions: pl.DataFrame) -> None:
    matches = json.loads((FIXTURES / f"matches_{GAME}.json").read_text())
    team = next(iter(matches[0]["teamsData"].values()))
    swapped = {s["playerOut"] for s in team["formation"]["substitutions"]}
    player = next(p for p in team["formation"]["lineup"] if p["playerId"] not in swapped)
    player["redCards"] = "30"
    ours = soccer_wyscout_minutes(matches, actions)
    assert ours.filter(pl.col("player_id") == str(player["playerId"]))["minutes_played"].to_list() == [30]


# --- the model's parts ------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("kind", ["spadl", "atomic"])
def test_the_features_are_socceractions_own(
    kind: str, actions: pl.DataFrame, atomic: pl.DataFrame, oracle: dict[str, pl.DataFrame]
) -> None:
    frame, theirs = (atomic if kind == "atomic" else actions), oracle[kind]
    ours = SoccerVAEP(atomic=kind == "atomic").features(frame)
    assert set(ours.columns) == {c[2:] for c in theirs.columns if c.startswith("f_")}
    fixed = {c for c in ours.columns if c.startswith("actiontype_interception_a") and kind == "atomic"}
    if kind == "spadl":
        fixed |= {c for c in ours.columns if c.startswith("goalscore")}
    for c in set(ours.columns) - fixed:
        gap = np.abs(ours[c].to_numpy().astype(float) - theirs[f"f_{c}"].to_numpy())
        # an angle of a pass straight back is pi or minus pi there, by rounding; 0 here
        assert (gap > 1e-3).mean() <= (0.001 if c.startswith("mov_angle") else 0), c
    if kind == "atomic":
        assert not any(theirs[f"f_{c}"].any() for c in fixed if theirs[f"f_{c}"].dtype == pl.Boolean)
        assert ours["actiontype_interception_a0"].sum() == (frame["type_name"] == "interception").sum() > 0
    else:
        # the original misses the own goal: France is one goal short from then on
        gap = ours["goalscore_diff"].to_numpy() - theirs["f_goalscore_diff"].to_numpy()
        own = int(frame.with_row_index().filter(pl.col("result_name") == "owngoal")["index"][0])
        assert not gap[: own + 1].any() and (np.abs(gap[own + 1 :]) == 1).all()


@pytest.mark.parametrize("kind", ["spadl", "atomic"])
def test_the_targets_and_values_are_socceractions_own(
    kind: str, actions: pl.DataFrame, atomic: pl.DataFrame, oracle: dict[str, pl.DataFrame]
) -> None:
    frame, theirs = (atomic if kind == "atomic" else actions).with_row_index("i"), oracle[kind]
    model = SoccerVAEP(atomic=kind == "atomic")
    labels = model.labels(frame.drop("i"))
    own = (
        frame.filter((pl.col("type_name") == "owngoal") | (pl.col("result_name") == "owngoal"))["i"].to_list()
        if (kind == "spadl")
        else []
    )
    for c in model.TARGETS:
        off = frame.filter(labels[c] != theirs[f"y_{c}"])["i"].to_list()
        assert all(any(o - 9 <= i <= o for o in own) for i in off), c
    assert labels["scores"].sum() > theirs["y_scores"].sum() - 1
    i = frame["i"].cast(pl.Int64)
    values = vaep._values(frame.drop("i"), i * 37 % 101 / 1000, i * 53 % 97 / 1500, model.atomic).with_columns(i=i)
    starts = frame.group_by("period_id").agg(pl.col("i").min())["i"].to_list()  # the original reaches over half-time
    allowed = {*starts, *(o + 1 for o in own)}
    for c in ("offensive_value", "defensive_value"):
        off = values.filter((pl.col(c) - theirs[f"v_{c}"]).abs() > 1e-9)["i"].to_list()
        assert set(off) <= allowed, c


def test_an_own_goal_counts_for_the_other_team(actions: pl.DataFrame) -> None:
    own = actions.with_row_index("i").filter(pl.col("result_name") == "owngoal")
    row = SoccerVAEP().labels(actions).row(own["i"][0], named=True)
    assert row == {"scores": False, "concedes": True}


def test_a_missing_place_stays_missing_and_is_not_borrowed(actions: pl.DataFrame) -> None:
    lost = actions.with_columns(start_x=pl.when(pl.col("action_id") == 500).then(None).otherwise("start_x"))
    out = SoccerVAEP().features(lost)
    where = [out[f"start_x_a{i}"].is_null().arg_true().to_list() for i in range(3)]
    assert where == [[500], [501], [502]]


def test_the_order_of_the_rows(actions: pl.DataFrame, atomic: pl.DataFrame) -> None:
    mixed = actions.sample(fraction=1, shuffle=True, seed=1)
    assert soccer_atomic_spadl(mixed).equals(atomic)
    with pytest.raises(ValueError, match="out of order"):
        SoccerVAEP().features(mixed)


def test_a_shoot_out_and_the_wrong_kind_are_refused(actions: pl.DataFrame, atomic: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="shoot-out"):
        SoccerVAEP().features(actions.with_columns(period_id=pl.lit(5, pl.Int64)))
    with pytest.raises(ValueError, match="atomic"):
        SoccerVAEP(atomic=True).features(actions)
    with pytest.raises(ValueError, match="SPADL"):
        SoccerVAEP().labels(atomic)
    with pytest.raises(NotFittedError):
        SoccerVAEP().rate(actions)
    with pytest.raises(NotFittedError):
        SoccerVAEP().save("nowhere")


# --- fitting and rating -----------------------------------------------------------------------------------------------
@pytest.mark.parametrize("kind", ["spadl", "atomic"])
def test_a_fitted_model_values_actions_and_survives_a_file(
    kind: str, actions: pl.DataFrame, atomic: pl.DataFrame, tmp_path: Path
) -> None:
    frame = atomic if kind == "atomic" else actions
    model = SoccerVAEP(atomic=kind == "atomic").fit(frame, rounds=20)
    rated = model.rate(frame)
    assert rated.columns[: frame.width] == frame.columns and rated.height == frame.height
    p = rated.select("p_scores", "p_concedes").to_numpy()
    assert ((p > 0) & (p < 1)).all()
    np.testing.assert_allclose(rated["vaep_value"], rated["offensive_value"] + rated["defensive_value"])
    goals = rated.filter((pl.col("type_name") == "goal") | (pl.col("type_name").str.starts_with("shot")))
    assert goals.sort("vaep_value")["vaep_value"][-1] > 0
    model.save(tmp_path / "model")
    again = SoccerVAEP.load(tmp_path / "model")
    assert again.atomic == model.atomic and again.rate(frame).equals(rated)
    assert model.rate(frame.clear()).is_empty()


def test_validation_stops_the_trees(actions: pl.DataFrame) -> None:
    first, second = (actions.filter(pl.col("period_id") == p) for p in (1, 2))
    model = SoccerVAEP().fit(first, validation=second, rounds={"scores": 200, "concedes": 200}, patience=3)
    assert all(m.num_boosted_rounds() < 200 for m in model.models.values())


def test_a_rating_is_the_sum_per_90_minutes(actions: pl.DataFrame) -> None:
    rated = SoccerVAEP().fit(actions, rounds=20).rate(actions)
    minutes = soccer_wyscout_minutes(json.loads((FIXTURES / f"matches_{GAME}.json").read_text()), actions)
    out = soccer_player_rating(rated, minutes)
    assert out.height == 27 and out["vaep_value_per_90"].is_sorted(descending=True)
    top = out.row(0, named=True)
    total = rated.filter(pl.col("player_id") == top["player_id"])["vaep_value"].sum()
    played = minutes.filter(pl.col("player_id") == top["player_id"])["minutes_played"].item()
    assert (top["vaep_value"], top["minutes"]) == (pytest.approx(total), played)
    assert top["vaep_value_per_90"] == pytest.approx(total * 90 / played)
    assert soccer_player_rating(rated, minutes, min_minutes=60)["minutes"].min() >= 60
    # The shortest appearances include two substitutes with the same number of minutes.
    shortest = minutes["minutes_played"].min()
    assert shortest == 14
    assert soccer_player_rating(rated, minutes.reverse(), min_minutes=shortest).equals(out)
    assert soccer_player_rating(rated, minutes, min_minutes=shortest + 1).equals(
        out.filter(pl.col("minutes") > shortest)
    )
    for player, played in minutes.select("player_id", "minutes_played").iter_rows():
        actions_for_player = rated.filter(pl.col("player_id") == player)
        row = out.filter(pl.col("player_id") == player).row(0, named=True)
        assert row["actions"] == actions_for_player.height
        for part in ("offensive_value", "defensive_value", "vaep_value"):
            expected = sum(actions_for_player[part])
            assert row[part] == pytest.approx(expected)
            assert row[f"{part}_per_90"] == pytest.approx(90 * expected / played)
    unseen = soccer_player_rating(rated.filter(pl.col("player_id") != top["player_id"]), minutes)
    assert unseen.filter(pl.col("player_id") == top["player_id"])["vaep_value_per_90"].to_list() == [0.0]
    second = pl.concat([rated, rated.with_columns(game_id=pl.lit("1"))])  # a match without minutes adds nothing
    assert soccer_player_rating(second, minutes).equals(out)
    with pytest.raises(ValueError, match="more than one row"):
        soccer_player_rating(rated, pl.concat([minutes, minutes]))
    with pytest.raises(ValueError, match="same type"):
        soccer_player_rating(rated, minutes.with_columns(pl.col("player_id").cast(pl.Int64)))


# --- the study --------------------------------------------------------------------------------------------------------
@pytest.fixture(scope="module")
def tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("fit_soccer_vaep", ROOT / "tools" / "fit_soccer_vaep.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_slope_and_the_clustered_error_are_known_ones(tool: ModuleType) -> None:
    rng = np.random.default_rng(1)
    z = rng.normal(-2, 1, 200_000)
    y = (rng.random(len(z)) < 1 / (1 + np.exp(-0.7 * z))).astype(float)
    assert tool.slope(y, 1 / (1 + np.exp(-z))) == pytest.approx(0.7, abs=0.02)
    # one row per cluster is the plain standard error; every row twice is the same number of clusters
    d = rng.normal(0.1, 1, 500)
    mean, se = tool.clustered(d, np.arange(500))
    assert (mean, se) == (pytest.approx(d.mean()), pytest.approx(d.std() / np.sqrt(500)))
    assert tool.clustered(np.repeat(d, 2), np.repeat(np.arange(500), 2)) == (pytest.approx(mean), pytest.approx(se))


def test_first_half_actions_stop_before_all_five_second_half_changes(actions: pl.DataFrame) -> None:
    matches = json.loads((FIXTURES / f"matches_{GAME}.json").read_text())
    half = actions.filter(pl.col("period_id") == 1)
    played = soccer_wyscout_minutes(matches, half)
    assert played.height == 22 and played["is_starter"].all()
    assert played["minutes_played"].to_list() == [48] * 22


def test_player_minutes_and_values_reconcile_with_the_socceraction_tables(
    oracle: dict[str, pl.DataFrame], actions: pl.DataFrame
) -> None:
    parts = ["offensive_value", "defensive_value", "vaep_value"]
    values = oracle["spadl"].select(
        pl.col("act_game_id", "act_player_id").name.strip_prefix("act_"),
        pl.col([f"v_{p}" for p in parts]).name.strip_prefix("v_"),
    )
    minutes = oracle["minutes"].with_columns(pl.lit(GAME).alias("game_id"), pl.col("player_id").cast(pl.String))
    got = soccer_player_rating(values, minutes)
    assert got.height == minutes.height == 27
    for pid, duration in minutes.select("player_id", "minutes_played").iter_rows():
        player = values.filter(pl.col("player_id") == pid)
        row = got.filter(pl.col("player_id") == pid).row(0, named=True)
        assert (row["minutes"], row["actions"]) == (duration, player.height)
        for part in parts:
            assert row[part + "_per_90"] == pytest.approx(sum(player[part]) * 90 / duration)

    # At the first substitution (55th minute plus first-half stoppage time),
    # player 8200 is on the team sheet but has no exposure yet.
    matches = json.loads((FIXTURES / f"matches_{GAME}.json").read_text())
    until_swap = (pl.col("period_id") == 1) | (pl.col("time_seconds") <= 600)
    partial = soccer_wyscout_minutes(matches, actions.filter(until_swap))
    assert partial.filter(pl.col("minutes_played") == 0)["player_id"].to_list() == ["8200"]
    so_far = soccer_player_rating(values.filter(actions.select(until_swap).to_series()), partial)
    assert so_far.height == 22 and "8200" not in so_far["player_id"]
