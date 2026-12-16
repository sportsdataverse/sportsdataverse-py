"""College basketball transfer moves and their team-strength impact (MBB core, WBB by ``league=``).

Every number here comes from real rows: the 2025-26 SEC and Big 12 teams' 2016-2026 player values and
ratings, and the league-wide frames the out-of-sample check reads. See
``tests/fixtures/cbb_transfer/README.md``.
"""

from __future__ import annotations

import importlib
import importlib.util
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal, assert_frame_not_equal

from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.mbb.mbb_transfer_impact import (
    _IMPACT_SCHEMA,
    _MOVES_SCHEMA,
    mbb_transfer_impact,
    mbb_transfer_moves,
)
from sportsdataverse.wbb import wbb_transfer_impact, wbb_transfer_moves

_mod = importlib.import_module("sportsdataverse.mbb.mbb_transfer_impact")
_ROOT = Path(__file__).resolve().parents[2]
_FIXTURES = _ROOT / "tests" / "fixtures" / "cbb_transfer"

_spec = importlib.util.spec_from_file_location(
    "cbb_transfer_evaluate", _ROOT / "tools" / "models" / "cbb_transfer_impact" / "evaluate.py"
)
evaluate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(evaluate)


def _install(monkeypatch, *, value=None, ratings=None) -> None:
    """Serve the real slices through the module's three loaders."""
    frames = {
        "_load_player_value": value
        if value is not None
        else pl.read_parquet(_FIXTURES / "mbb_player_value_slice.parquet"),
        "_load_ratings": ratings if ratings is not None else pl.read_parquet(_FIXTURES / "mbb_ratings_slice.parquet"),
        "_conferences": pl.read_parquet(_FIXTURES / "mbb_d1_slice.parquet"),
    }
    for name, frame in frames.items():
        monkeypatch.setattr(_mod, name, lambda seasons, league, f=frame: f.filter(pl.col("season").is_in(seasons)))


def test_a_direct_transfer_is_one_in_and_one_out_with_his_prior_season_value(monkeypatch) -> None:
    """KeShawn Murphy, Mississippi State (344) in 2024-25, Auburn (2) in 2025-26."""
    _install(monkeypatch)
    moves = mbb_transfer_moves(2026)
    assert moves.schema == _MOVES_SCHEMA
    murphy = moves.filter(pl.col("player_id") == "4683756")
    assert murphy.select("team_id", "direction", "prior_team_id", "prior_season").rows() == [
        ("2", "in", "344", 2025),
        ("344", "out", "344", 2025),
    ]
    # worked from the fixture by hand: (box BPM + 1.66) * 5 * his minutes / the team's
    team = pl.read_parquet(_FIXTURES / "mbb_player_value_slice.parquet").filter(
        (pl.col("season") == 2025) & (pl.col("team_id") == "344")
    )
    him = team.filter(pl.col("player_id") == "4683756").row(0, named=True)
    expected = (him["box_bpm"] + 1.66) * 5 * him["min"] / team["min"].sum()
    assert murphy["talent_points"].to_list() == pytest.approx([expected, expected], abs=1e-4)
    assert expected > 5


def test_a_sit_out_year_is_one_move_in_the_season_he_plays_again(monkeypatch) -> None:
    """Davion Mitchell played for Auburn (2) in 2017-18, sat out, then played for Baylor (239) in 2019-20."""
    _install(monkeypatch)
    moves = mbb_transfer_moves([2019, 2020, 2021]).filter(pl.col("player_id") == "4278053")
    assert moves.select("season", "team_id", "direction", "prior_season").rows() == [
        (2020, "2", "out", 2018),
        (2020, "239", "in", 2018),
    ]
    impact = mbb_transfer_impact(2020)
    everyone = mbb_transfer_moves(2020)
    auburn_out = everyone.filter((pl.col("team_id") == "2") & (pl.col("direction") == "out"))
    auburn = impact.filter(pl.col("team_id") == "2").row(0, named=True)
    baylor = impact.filter(pl.col("team_id") == "239").row(0, named=True)
    # Baylor gains him; Auburn had already lost him a season earlier, so its 2020 net does not move
    assert baylor["transfers_in"] >= 1
    assert auburn["transfers_out"] == auburn_out.filter(pl.col("prior_season") == 2019).height < auburn_out.height


def test_a_first_season_or_a_stayer_is_not_a_move(monkeypatch) -> None:
    _install(monkeypatch)
    value = pl.read_parquet(_FIXTURES / "mbb_player_value_slice.parquet")
    played = value.filter((pl.col("season") == 2026) & (pl.col("min") > 0))
    before = value.filter(pl.col("season").is_between(2022, 2025) & (pl.col("min") > 0))
    newcomers = set(played["player_id"]) - set(before["player_id"])
    stayers = played.join(before.filter(pl.col("season") == 2025), on=["player_id", "team_id"], how="semi")
    moved = set(mbb_transfer_moves(2026)["player_id"])
    assert len(newcomers) > 50 and stayers.height > 50
    assert not moved & newcomers
    assert not moved & set(stayers["player_id"])


def test_changing_teams_in_mid_season_is_not_a_second_move_when_he_stays() -> None:
    """A player on A and B in one season and on B the next moved once, not twice."""
    played = pl.DataFrame(
        {
            "season": [2024, 2025, 2025, 2026],
            "team_id": ["A", "A", "B", "B"],
            "player_id": ["p"] * 4,
            "player": ["P"] * 4,
            "min": [300.0, 100.0, 200.0, 500.0],
            "box_bpm": [1.0] * 4,
            "talent_points": [1.0] * 4,
        }
    )
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(_mod, "_player_seasons", lambda seasons, league: played.filter(pl.col("season").is_in(seasons)))
        assert mbb_transfer_moves(2026).height == 0
        assert mbb_transfer_moves(2025).filter(pl.col("direction") == "in")["team_id"].to_list() == ["B"]


def _scrambled(frame: pl.DataFrame, column: str, first: int, last: int) -> pl.DataFrame:
    """``frame`` with ``column`` negated in seasons ``first`` to ``last``."""
    hit = pl.col("season").is_between(first, last)
    return frame.with_columns(pl.when(hit).then(-pl.col(column)).otherwise(pl.col(column)).alias(column))


def test_the_target_season_never_enters_its_own_forecast(monkeypatch) -> None:
    """The as-of boundary: what 2025 and 2026 produced cannot change the 2025 forecast.

    Mutation proof: with ``season <= target_season`` as the training filter, or with the target
    season's own box BPM as the talent measure, the first comparison fails.
    """
    value = pl.read_parquet(_FIXTURES / "mbb_player_value_slice.parquet")
    ratings = pl.read_parquet(_FIXTURES / "mbb_ratings_slice.parquet")
    _install(monkeypatch)
    real = mbb_transfer_impact(2025)
    assert real["pred_em_delta"].null_count() == 0 and real.height == 32

    _install(
        monkeypatch,
        value=_scrambled(value, "box_bpm", 2025, 2026),
        ratings=_scrambled(ratings, "adj_em", 2025, 2026),
    )
    assert_frame_equal(mbb_transfer_impact(2025), real)

    # and the check can fail: the season before the target does move the forecast, through either input
    for kwargs in (
        {"value": _scrambled(value, "box_bpm", 2024, 2024)},
        {"ratings": _scrambled(ratings, "adj_em", 2024, 2024)},
    ):
        _install(monkeypatch, **kwargs)
        assert_frame_not_equal(mbb_transfer_impact(2025), real)


def test_a_season_scores_the_same_alone_or_in_a_list(monkeypatch) -> None:
    _install(monkeypatch)
    both = mbb_transfer_impact([2026, 2024])
    assert both["season"].unique().sort().to_list() == [2024, 2026]
    alone = mbb_transfer_impact(2024)
    assert_frame_equal(both.filter(pl.col("season") == 2024), alone)


def test_impact_sums_the_moves_and_keeps_teams_with_none(monkeypatch) -> None:
    _install(monkeypatch)
    impact = mbb_transfer_impact(2021)
    assert impact.schema == _IMPACT_SCHEMA
    assert impact.height == 32  # every Division I team in the slice, moves or not
    assert (impact["transfers_in"] + impact["transfers_out"] == 0).any()
    moves = mbb_transfer_moves(2021)
    assert impact["transfers_in"].sum() == moves.filter(pl.col("direction") == "in").height
    assert impact["talent_in"].sum() == pytest.approx(
        moves.filter(pl.col("direction") == "in")["talent_points"].sum(), abs=1e-6
    )
    assert (impact["net_transfer_talent"] - impact["talent_in"] + impact["talent_out"]).abs().max() < 1e-9
    assert isinstance(mbb_transfer_impact(2021, return_as_pandas=True), pd.DataFrame)


def test_arguments() -> None:
    for bad in (2006, [2007, 2005]):
        with pytest.raises(SeasonNotFoundError):
            mbb_transfer_moves(bad)
    for fn in (wbb_transfer_moves, wbb_transfer_impact):  # the women's box is complete from 2017
        with pytest.raises(SeasonNotFoundError):
            fn(2017)
    with pytest.raises(ValueError, match="unknown league"):
        mbb_transfer_impact(2025, league="nba")
    assert mbb_transfer_moves([]).schema == _MOVES_SCHEMA
    assert mbb_transfer_impact([]).schema == _IMPACT_SCHEMA


@pytest.mark.parametrize(
    ("league", "max_mae"),
    # observed 2026-12-15: 5.858 (mean reversion 6.016) and 7.285 (7.540)
    [("mens", 5.90), ("womens", 7.33)],
)
def test_transfer_talent_beats_mean_reversion_out_of_sample(league: str, max_mae: float) -> None:
    """The out-of-sample result in the docstring, recomputed from the league-wide frames."""
    labeled = pl.read_parquet(_FIXTURES / f"{league}_labeled.parquet")
    pred = evaluate.predictions(labeled, evaluate.TARGETS[league])
    assert pred["season"].n_unique() == len(evaluate.TARGETS[league])
    mae = {c: (pred[c] - pred["em_delta"]).abs().mean() for c in ("zero", "revert", "model")}
    assert mae["model"] < max_mae
    assert mae["model"] < mae["revert"] < mae["zero"]
    for cluster in ("season", "team_id"):
        diff, _lo, hi = evaluate.paired_ci(pred, "model", "revert", cluster)
        assert diff < hi < 0, cluster
