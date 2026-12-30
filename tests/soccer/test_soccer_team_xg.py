"""Expected goals from a box score, on three of ESPN's box scores, and the fit rerun on the saved matches."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.soccer import soccer_team_xg, team_xg
from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "soccer_team_xg"
SHOT, PENALTY = team_xg.SHOT_XG, team_xg.PENALTY_XG


def _stats(game_id: int) -> pl.DataFrame:
    summaries = json.loads((FIXTURES / "summaries.json").read_text())
    return parse_soccer_summary(summaries[str(game_id)], section="team_stats").with_columns(game_id=pl.lit(game_id))


@pytest.fixture(scope="module")
def tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("fit_soccer_team_xg", ROOT / "tools" / "fit_soccer_team_xg.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_match_is_its_counts_times_the_weights():
    # Union Omaha 3-0 Spokane Velocity, the 2024 USL League One final: 20 shots against 2
    stats = _stats(723387)
    out = soccer_team_xg(stats)
    assert out.columns == [*stats.columns, "team_xg"]
    expected = {"Union Omaha": 20 * SHOT, "Spokane Velocity FC": 2 * SHOT}
    assert dict(out.select("team_name", "team_xg").iter_rows()) == pytest.approx(expected)


def test_a_missed_penalty_is_worth_a_penalty_and_no_shot():
    # 11 shots; 18 shots, one of them a penalty that was not scored
    out = soccer_team_xg(_stats(726821)).sort(pl.col("total_shots").cast(pl.Int64))
    assert out["team_xg"].to_list() == pytest.approx([11 * SHOT, 17 * SHOT + PENALTY])


def test_a_match_without_a_box_score_is_null_beside_one_that_has_it():
    # ESPN sends zeros for every count of 727020
    out = soccer_team_xg(pl.concat([_stats(727020), _stats(723387)], how="diagonal_relaxed"))
    assert out.group_by("game_id").agg(pl.col("team_xg").null_count()).sort("game_id").rows() == [
        (723387, 0),
        (727020, 2),
    ]


def test_a_missing_count_is_null():
    stats = _stats(723387)
    for column in ("total_shots", "penalty_kick_shots"):
        assert soccer_team_xg(stats.drop(column))["team_xg"].to_list() == [None, None]


def test_no_rows_in_no_rows_out():
    for empty in (_stats(723387).clear(), pl.DataFrame()):
        out = soccer_team_xg(empty)
        assert out.shape == (0, empty.width + 1) and out.schema["team_xg"] == pl.Float64


def test_pandas():
    out = soccer_team_xg(_stats(723387), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and out["team_xg"].notna().all()


def test_the_weights_are_the_fit_on_the_saved_matches(tool: ModuleType):
    # every team match of the two seasons, with ESPN's counts; no other provider's data is needed for the fit
    train = tool.usable(pl.read_parquet(FIXTURES / "fit_matches.parquet"))
    assert train.height == 6716
    weights = tool.fit(train)
    assert weights["one value"].round(4).tolist() == [SHOT, SHOT, PENALTY]
    # what the two rejected ways gave, as the page reports them
    assert weights["same match"].round(4).tolist() == [0.2901, 0.0003, PENALTY]
    assert weights["other matches"].round(4).tolist() == [0.2452, 0.0235, PENALTY]


def test_a_measured_zero_is_distinct_from_an_absent_box() -> None:
    stats = pl.read_parquet(FIXTURES / "fit_matches.parquet").filter(pl.col("game_id").is_in([638002, 638202]))
    out = soccer_team_xg(stats.rename({"shots": "total_shots", "pens": "penalty_kick_shots"}))
    assert out.filter(pl.col("game_id") == 638202)["team_xg"].to_list() == [None, None]
    played = out.filter(pl.col("game_id") == 638002).sort("team_id")
    assert played["team_xg"].to_list() == pytest.approx([0.0, 12 * SHOT])
