"""The college home edge study (``tools/models/college_home_edge``) and the switch it leaves in the constants.

Real games only: the committed 2024 schedules, results and boxes. The committed result files are checked against the written rule.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_adjustment_ledger import adjustment_ledger
from sportsdataverse.mbb.mbb_college_season import split_season
from sportsdataverse.mbb.mbb_prediction_constants import get_constants
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, raw_game_efficiency
from tools.models.college_home_edge import edge as he

FIX = Path(__file__).resolve().parents[1] / "fixtures"
# one men's 2024 box has no turnovers and is left out of the ratings; the warning itself is asserted by
# tests/mbb/test_mbb_team_ratings.py::test_zero_turnover_game_is_dropped_with_a_warning
pytestmark = pytest.mark.filterwarnings(
    r"ignore:raw_game_efficiency\x3a dropped 2 team-game row\(s\) from 1 game\(s\) whose box score has 0 turnovers "
    r"under every turnover key\x3a \['401600077'\]:UserWarning"
)


@pytest.fixture(scope="module", params=["mbb", "wbb"])
def season(request) -> tuple[str, pl.DataFrame]:
    lg = request.param
    sched = pl.read_parquet(FIX / "bb_college_season" / f"{lg}_schedule_2024.parquet")
    box = pl.read_parquet(FIX / f"{lg}_prediction" / "team_box_2024.parquet")
    return lg, raw_game_efficiency(split_season(sched)[0], box)


def _home_miss(eff: pl.DataFrame, rated: pl.DataFrame, edge: float) -> float:
    """Mean over home games of the home side's net efficiency beyond the two ratings and ``edge``."""
    em = rated.select("team_id", "adj_em")
    g = (
        eff.filter(pl.col("is_home") & ~pl.col("neutral_site"))
        .join(em, on="team_id", validate="m:1")
        .join(em.rename({"team_id": "opp_team_id", "adj_em": "opp_em"}), on="opp_team_id", validate="m:1")
    )
    return float((g["off_eff"] - g["def_eff"] - g["adj_em"] + g["opp_em"]).mean()) - edge


def test_the_shipped_ratings_still_use_hfa():
    for league in ("mens", "womens"):
        c = get_constants(league)
        assert c.home_edge is None
        assert c.rating_edge == c.hfa


def test_the_measured_edge_leaves_no_home_miss_and_todays_does(season):
    """At the least-squares edge the engine's own misses average 0 at home; at today's they don't (observed 1.3 and 1.1)."""
    lg, eff = season
    league = he.LEAGUES[lg]
    edge = he.season_edge(eff)["edge"]
    with he.edge_set(lg, edge):
        assert abs(_home_miss(eff, adjust_efficiency(eff, league=league, max_iter=2000, tol=1e-8), edge)) < 1e-3
    today = get_constants(league).rating_edge
    assert _home_miss(eff, adjust_efficiency(eff, league=league, max_iter=2000, tol=1e-8), today) > 0.9


def test_the_switch_moves_the_ratings_and_the_ledger_together_but_not_hfa(season):
    lg, eff = season
    league = he.LEAGUES[lg]
    before = adjust_efficiency(eff, league=league)
    points = get_constants(league).hfa
    with he.edge_set(lg, 5.0):
        rated = adjust_efficiency(eff, league=league)
        ledger = adjustment_ledger(eff, league=league)
        assert get_constants(league).hfa == points
    assert (before["adj_em"] - rated["adj_em"]).abs().max() > 0.5
    assert sorted(ledger["home_term"].unique().to_list()) == [-5.0, 0.0, 5.0]
    sums = ledger.group_by("team_id").agg(pl.col("contribution_em").sum())
    j = sums.join(rated, on="team_id", validate="1:1")
    assert (j["contribution_em"] - j["adj_em"]).abs().max() < 1e-2
    assert get_constants(league).home_edge is None


def test_the_committed_result_follows_from_the_committed_rule():
    """Recomputes each part's verdict from the numbers beside it; both leagues fail, so ``home_edge`` stays unset."""
    plain = {"mbb": 4.6940, "wbb": 4.1599}
    measured, scored = (json.loads(p.read_text()) for p in (he.MEASURED, he.SCORED))
    for lg in he.LEAGUES:
        by_season = measured[lg]["by_season"]
        fit = [by_season[str(s)] for s in (*range(2012, 2021), 2022)]
        by_hand = sum(v["edge"] * v["games"] for v in fit) / sum(v["games"] for v in fit)
        assert measured[lg]["constant"] == plain[lg] == round(by_hand, 4) == round(he.constant(by_season, he.FIT), 4)
        assert all(v["edge"] > measured[lg]["today"] for v in measured[lg]["by_season"].values())
        r = scored[lg]
        today, fixed = r["bias_today"], r["bias_fixed"]
        assert r["rule"] == {
            "fault_there_today": today["range"][1] < 0,
            "fault_gone": abs(fixed["slope"]) < abs(today["slope"]) and fixed["range"][0] <= 0 <= fixed["range"][1],
            "no_harm": r["range"][1] <= he.MAX_UPPER
            and max(r["by_season"].values()) <= he.MAX_SEASON
            and r["margin_miss_change"] <= he.MAX_MISS,
        }
        assert not any(r["rule"].values())
