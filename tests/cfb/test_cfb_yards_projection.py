"""``project_cfb_yards`` against the study that tested the method, on two real 2026 games."""

from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb import cfb_yards_projection as yards, project_cfb_yards

FIXTURES = Path(__file__).parents[1] / "fixtures" / "cfb_yards_projection"
WEEK = 9


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"{name}_2026.parquet")


@pytest.fixture()
def frames() -> dict[str, pl.DataFrame]:
    return {name: _read(name) for name in ("schedule", "player_box", "ratings_weekly")}


@pytest.mark.parametrize(
    ("table", "keys"),
    [("teams", ["game_id", "team_id", "stat"]), ("players", ["game_id", "team_id", "athlete_id", "stat"])],
)
def test_matches_the_study(frames, table, keys):
    study = _read(f"study_{table}").sort(keys)
    ours = project_cfb_yards(2026, WEEK, **frames)[table].select(study.columns).sort(keys)
    assert_frame_equal(ours, study, abs_tol=1e-9)


def test_a_game_yet_to_be_played_projects_the_same(frames):
    played = project_cfb_yards(2026, WEEK, **frames)
    target = pl.col("week") == WEEK
    games = frames["schedule"].filter(target)["game_id"].implode()
    frames["schedule"] = frames["schedule"].with_columns(
        pl.when(target).then(False).otherwise(pl.col("completed")).alias("completed"),
        pl.when(target).then(None).otherwise(pl.col("status")).alias("status"),
    )
    frames["player_box"] = frames["player_box"].filter(~pl.col("game_id").is_in(games))
    upcoming = project_cfb_yards(2026, WEEK, **frames)
    assert upcoming["teams"].height == 8
    for table in ("teams", "players"):
        assert_frame_equal(upcoming[table], played[table])


def test_a_canceled_game_is_not_projected(frames):
    canceled = pl.col("game_id") == 401856734
    frames["schedule"] = frames["schedule"].with_columns(
        pl.when(canceled).then(False).otherwise(pl.col("completed")).alias("completed"),
        pl.when(canceled).then(pl.lit("STATUS_CANCELED")).otherwise(pl.col("status")).alias("status"),
    )
    assert project_cfb_yards(2026, WEEK, **frames)["teams"]["game_id"].unique().to_list() == [401858281]


def test_nothing_is_projected_before_three_games_or_without_ratings(frames):
    assert project_cfb_yards(2026, **frames)["teams"]["week"].min() >= 4
    frames["ratings_weekly"] = frames["ratings_weekly"].filter(pl.col("through_week") < WEEK - 1)
    assert project_cfb_yards(2026, WEEK, **frames)["teams"].is_empty()


def test_team_feature_matrix_retains_fitted_order_including_empty_weeks(frames):
    games = yards._team_games(**frames)
    rows = yards._projection_rows(games)
    assert rows
    for stat, fit in yards._load_params()["team"].items():
        prior, average = fit["prior_games"], fit["league_average"]
        early = yards._projection_rows([g for g in games if g.week <= 3])
        empty = yards._team_features(early, stat, prior, average)
        assert empty.shape == (0, 5) and empty.dtype == np.float64
        features = yards._team_features(rows, stat, prior, average)
        assert features.shape == (len(rows), 5) and features.dtype == np.float64
        for row, values in zip(rows, features, strict=True):
            assert values.tolist() == pytest.approx(
                [
                    1.0,
                    (sum(g.totals[stat] for g in row.history) + prior * average) / (len(row.history) + prior),
                    (sum(g.totals[stat] for g in row.allowed) + prior * average) / (len(row.allowed) + prior),
                    row.game.rating - row.game.opponent_rating,
                    row.game.home,
                ]
            )


def test_the_split_adds_up_to_the_team(frames):
    rows = [row for row in yards._projection_rows(yards._team_games(*frames.values())) if row.game.week == WEEK]
    fitted = yards._load_params()["player"]["receiving"]["split"]
    assert len(rows) == 4
    for row in rows:
        players = yards._player_history(row, "receiving")
        assert yards._split_team_yards(players, 250.0, **(fitted | {"other_volume": 0})).sum() == pytest.approx(250.0)
        # the fitted "anyone else" part takes the rest
        assert 200 < yards._split_team_yards(players, 250.0, **fitted).sum() < 250


def test_listed_players_stay_under_the_team(frames):
    out = project_cfb_yards(2026, WEEK, **frames)
    team = {(g, t, s): p for g, t, s, p in out["teams"].select("game_id", "team_id", "stat", "projection").iter_rows()}
    listed = out["players"].group_by("game_id", "team_id", "stat").agg(pl.col("projection").sum())
    assert listed.height == 12
    for game, team_id, stat, projection in listed.iter_rows():
        assert projection < team[game, team_id, stat.replace("receiving", "passing")]


def test_empty_inputs_keep_the_columns(frames):
    out = project_cfb_yards(2026, **{name: frame.clear() for name, frame in frames.items()})
    assert out["teams"].schema == pl.Schema(yards._TEAM_SCHEMA)
    assert out["players"].schema == pl.Schema(yards._PLAYER_SCHEMA)


def test_pandas_in_and_out(frames):
    ours = project_cfb_yards(2026, WEEK, **{k: v.to_pandas() for k, v in frames.items()}, return_as_pandas=True)
    assert isinstance(ours["players"], pd.DataFrame)
    assert ours["players"]["athlete_id"].dtype == "int64"
    assert len(ours["players"]) == _read("study_players").height


def test_the_held_out_seasons_are_not_in_the_fit():
    assert yards._load_params()["trained_seasons"] == [2021, 2022, 2023, 2024]


def test_training_targets_keep_the_team_feature_order(frames):
    from tools.models.cfb_yards_projection.fit import _actual

    rows = [r for r in yards._projection_rows(yards._team_games(**frames)) if r.game.totals]
    assert len(rows) == 4
    for stat, fit in yards._load_params()["team"].items():
        targets = _actual(rows, stat)
        features = yards._team_features(rows, stat, fit["prior_games"], fit["league_average"])
        assert targets.dtype == np.float64 and targets.shape == (features.shape[0],)
        category = stat.removesuffix("_yards")
        totals = [sum(line[1] for line in r.game.lines[category].values()) for r in rows]
        np.testing.assert_array_equal(targets, totals)
        np.testing.assert_array_equal(_actual(rows[::-1], stat), targets[::-1])
        assert _actual([], stat).shape == (0,)

    rows[1].game.totals.pop("passing_yards")
    with pytest.raises(KeyError, match="passing_yards"):
        _actual(rows, "passing_yards")
    rows[1].game.totals["passing_yards"] = float("nan")
    with pytest.raises(ValueError, match="finite passing_yards"):
        _actual(rows, "passing_yards")


@pytest.mark.parametrize("shift", [-1, 1])
def test_player_frame_rejects_misaligned_team_predictions(frames, shift):
    rows = [row for row in yards._projection_rows(yards._team_games(**frames)) if row.game.week == WEEK]
    assert len(rows) > 1
    params = yards._load_params()
    predictions = yards._project_teams(rows, params)
    mismatched = {
        stat: values[:-1] if shift < 0 else np.append(values, values[-1]) for stat, values in predictions.items()
    }
    with pytest.raises(ValueError, match="zip"):
        yards._player_frame(rows, mismatched, params, {})
