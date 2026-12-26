"""``tools/models/one_hockey_xg/study.py`` on released NHL and PWHL plays."""

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.pwhl._impact_contract import adapt_pwhl_pbp
from tools.models.one_hockey_xg import study as s

FIXTURES = Path(__file__).parents[1] / "fixtures"


@pytest.fixture(scope="module")
def nhl() -> pl.DataFrame:
    # These rows are in the order they were played; the file only lacks the column that says so.
    plays = pl.read_parquet(FIXTURES / "nhl_player_impact/shot_value_pbp.parquet")
    return plays.with_row_index("event_idx").select(s.COLUMNS)


@pytest.fixture(scope="module")
def pwhl() -> pl.DataFrame:
    return adapt_pwhl_pbp(pl.read_parquet(FIXTURES / "pwhl_player_impact/penalty_shot_pbp.parquet")).select(s.COLUMNS)


@pytest.mark.parametrize("league", ["nhl", "pwhl"])
def test_only_shots_on_goal_with_a_goalie_in_net_are_kept(league: str, request: pytest.FixtureRequest) -> None:
    plays = request.getfixturevalue(league)
    on_goal = plays.filter(pl.col("event_type").is_in(s.SHOTS) & (pl.col("period_type") != "SHOOTOUT"))
    penalty = on_goal.filter(
        pl.col("secondary_type").fill_null("").str.contains("(?i)penalty.shot")
        | (pl.min_horizontal("home_skaters", "away_skaters") < 1)
    )
    empty = on_goal.filter(pl.col("empty_net").fill_null(False))
    out = s.shots(plays)
    assert penalty.height + empty.height >= 1
    assert out.height == on_goal.height - penalty.height - empty.height
    assert (
        out["goal"].sum()
        == (on_goal["event_type"] == "GOAL").sum() - empty.height - (penalty["event_type"] == "GOAL").sum()
    )
    assert sum(out.null_count().row(0)) == 0


def test_only_the_period_recorded_the_wrong_way_round_is_turned(nhl: pl.DataFrame, pwhl: pl.DataFrame) -> None:
    # Game 161's first period: 14 of the 16 shots are in the shooter's own half.
    turned = s.right_way_round(pwhl)
    assert set(pwhl.filter(turned["x_fixed"] != pwhl["x_fixed"])["period"]) == {1}
    first = pl.col("period") == 1
    assert turned.filter(first)["x_fixed"].equals(-pwhl.filter(first)["x_fixed"])
    assert s.right_way_round(nhl).equals(nhl)


@pytest.mark.parametrize("league", ["nhl", "pwhl"])
def test_both_feeds_put_the_shooters_net_on_the_same_side(league: str, request: pytest.FixtureRequest) -> None:
    out = s.shots(request.getfixturevalue(league))
    assert (out["x"] > 25).mean() > 0.9
    # A blocked shot belongs to the team that blocked it, so the other team shot next most of the time.
    after_block = out.filter(pl.col("last_was_block") == 1)
    assert (after_block["last_x"].filter(after_block["last_same_team"] == 0) > 0).mean() > 0.9


def test_the_play_before_is_read_from_the_shooters_side(nhl: pl.DataFrame) -> None:
    kept = nhl.filter(pl.col("event_type").is_in(s.EVENTS) & (pl.col("period_type") != "SHOOTOUT"))
    kept = kept.sort("game_id", "event_idx")
    game = kept["game_id"][0]
    rows = kept.filter(pl.col("game_id") == game).rows(named=True)
    first = next(i for i, r in enumerate(rows) if r["event_type"] in s.SHOTS)
    shot, before = rows[first], rows[first - 1]
    side = 1 if shot["event_team_abbr"] == shot["home_abbr"] else -1
    out = s.shots(nhl).filter(pl.col("game_id") == game).row(0, named=True)
    assert out["last_seconds"] == shot["game_seconds"] - before["game_seconds"]
    assert (out["last_x"], out["last_y"]) == (before["x_fixed"] * side, before["y_fixed"] * side)
    assert out["last_same_team"] == (before["event_team_abbr"] == shot["event_team_abbr"])
    assert out["distance"] == pytest.approx(np.hypot(s.NET - shot["x_fixed"] * side, shot["y_fixed"]))


def test_a_model_scored_against_itself_does_not_change(nhl: pl.DataFrame) -> None:
    d = s.shots(nhl).with_columns(season=pl.lit(2026), own=0.02 + 0.3 * pl.col("goal"))
    d = d.with_columns(same=pl.col("own"), worse=pl.lit(0.1))
    out = s.compare(d, ["own", "same", "worse"])["models"]
    assert out["same"]["change_from_own"] == 0 and out["same"]["range"] == [0, 0]
    assert out["worse"]["range"][0] > 0
    assert out["own"]["auc"] == 1 and out["worse"]["auc"] == pytest.approx(0.5)
    assert out["worse"]["goals_over_expected"] == pytest.approx(d["goal"].sum() / (0.1 * d.height))


@pytest.mark.parametrize(
    ("women", "men", "passes"), [(-0.001, 0.0002, True), (0.0001, 0.0, False), (-0.001, 0.0003, False)]
)
def test_the_rule_needs_both_leagues(women: float, men: float, passes: bool) -> None:
    def result(top: float) -> dict:
        return {"models": {"both": {"range": [-0.01, top]}}}

    assert s.judge(result(women), result(men))["pass"] is passes


def test_the_recorded_verdict_is_the_one_the_rule_gives() -> None:
    result = json.loads((s.HERE / "result.json").read_text(encoding="utf-8"))
    assert result["verdict"] == s.judge(result["pwhl"], result["nhl"])
    assert not result["verdict"]["pass"]
