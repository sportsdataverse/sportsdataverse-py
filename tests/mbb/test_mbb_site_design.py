"""The home-court and travel terms of ``tools/models/mbb_prediction/site_design.py``, and its recorded result."""

import json
import math
from typing import Any

import numpy as np
import polars as pl
import pytest

from tools.models.mbb_prediction import site_design as sd

GOOD: dict[str, Any] = {
    "today": {"change": -0.0006, "range": [-0.0009, -0.0001]},
    "court": {"change": -0.0004, "range": [-0.0007, -0.0001]},
    "by_season": {"2023": 0.0004, "2024": -0.001},
    "unseen": -0.0001,
    "off": 0.05,
    "off_today": 0.04,
}


def test_terms_are_the_away_burden_less_the_home_burden() -> None:
    rows = [  # game, team, home side, km from home, m above home, days off
        (1, 10, True, 0.0, 0.0, 6),
        (1, 20, False, 900.0, 1500.0, 0),  # far, high and on a back-to-back
        (2, 10, True, 400.0, -300.0, 1),  # a neutral site below the first team's home
        (2, 20, False, 100.0, 50.0, None),  # the second team's opener counts as rested
        (3, 10, True, 0.0, 0.0, 2),
        (3, 30, False, None, None, 2),  # a team with no home on file
    ]
    names = ["game_id", "team_id", "is_home", "dist_from_home_km", "elev_diff_m", "rest_days"]
    t = sd.site_terms(pl.DataFrame(rows, schema=names, orient="row")).sort("game_id")
    assert t["dist"].to_list() == pytest.approx([math.log(10), math.log(2) - math.log(5), 0.0])
    assert t["climb"].to_list() == pytest.approx([1.5, 0.05, 0.0])
    assert t["tired"].to_list() == [3.0, -2.0, 0.0]
    assert t["placed"].to_list() == [True, True, False]
    assert t["home_team_id"].to_list() == ["10"] * 3


def _games(rows: list[tuple[int, str, str, bool, float]]) -> pl.DataFrame:
    """Games with no expected margin: season, home, away, neutral site, home margin."""
    names = ["season", "home_team_id", "away_team_id", "neutral_site", "margin"]
    return pl.DataFrame(rows, schema=names, orient="row").with_columns(
        pl.lit(0.0).alias("base"), pl.lit(0.0).alias("gap")
    )


def test_own_court_reads_earlier_seasons_only() -> None:
    g = _games(
        [
            (2018, "a", "b", False, 6.0),
            (2018, "b", "a", False, 0.0),
            (2018, "a", "b", True, 50.0),  # a neutral game is in nobody's record
            (2019, "a", "b", False, 40.0),
        ]
    )
    records = sd.court_records(g, {"home": 3.0, "gap": 0.0})
    # a: 3 points better than expected at home and away alike, so no court of its own
    assert dict(sd.own_court(records, 2019, 0.0).iter_rows())["a"] == pytest.approx(0.0)
    later = dict(sd.own_court(records, 2020, 0.5).iter_rows())
    assert later["a"] == pytest.approx(((3 + 37) / 2 - 3) * (2 / 3) / (2 / 3 + 0.5))
    assert sd.own_court(records, 2018, 0.0).is_empty()


def test_own_court_skips_2021_and_stops_after_five_seasons() -> None:
    g = _games([(s, h, a, False, 10.0 * (h == "a")) for s in range(2015, 2023) for h, a in (("a", "b"), ("b", "a"))])
    records = sd.court_records(g, {"home": 0.0, "gap": 0.0})
    odd = records.with_columns(
        pl.when(pl.col("season").is_in([2016, 2021])).then(999.0).otherwise("sum_home").alias("sum_home")
    )
    assert sd.own_court(odd, 2023, 40.0).equals(sd.own_court(records, 2023, 40.0))  # 2022, 2020, 2019, 2018 and 2017
    assert not sd.own_court(odd, 2022, 40.0).equals(sd.own_court(records, 2022, 40.0))  # reaches back to 2016


def test_added_points_at_home_and_at_a_neutral_site() -> None:
    g = pl.DataFrame(
        {"neutral_site": [False, True], "dist": [2.0, 1.0], "climb": [1.0, 0.0], "tired": [0.0, 1.0], "own": [0.5, 0.0]}
    )
    frozen = {"court": {"home": 0.4}, "travel": {"home": -0.6, "dist": 0.5, "climb": 0.3, "tired": 0.1}}
    s = sd.shifts(g, frozen)
    assert s["today"].to_list() == [0.0, 0.0]
    assert s["court"].to_list() == pytest.approx([0.4, 0.0])
    assert s["travel"].to_list() == pytest.approx([-0.6 + 1.0 + 0.3, 0.6])
    assert s["team_court"].to_list() == pytest.approx([0.9, 0.0])


@pytest.mark.parametrize(
    ("change", "failed"),
    [
        ({}, None),
        ({"today": {"change": -0.0004, "range": [-0.0009, -0.0001]}}, "gain"),
        ({"today": {"change": -0.0006, "range": [-0.0012, 0.0001]}}, "gain"),
        ({"court": {"change": -0.0004, "range": [-0.0009, 0.0001]}}, "beyond_the_constant"),
        ({"by_season": {"2023": 0.0006, "2024": -0.002}}, "no_season_worse"),
        ({"unseen": 0.0}, "unseen_seasons"),
        ({"off": 0.07}, "calibration_slope"),
    ],
)
def test_the_pass_mark_needs_all_five_checks(change: dict[str, Any], failed: str | None) -> None:
    v = sd.verdict(**{**GOOD, **change})
    assert v["passed"] is (failed is None)
    assert [k for k, ok in v["checks"].items() if not ok] == ([failed] if failed else [])


@pytest.mark.parametrize("lg", ["mbb", "wbb"])
def test_the_recorded_verdict_follows_from_the_recorded_scores(lg: str) -> None:
    r = json.loads((sd.HERE / f"site_design_{lg}.json").read_text(encoding="utf-8"))
    slope = r["all_plays"]["calibration_slope"]
    for v in sd.CANDIDATES:
        assert r["rule"][v] == sd.verdict(
            r["all_plays"]["against_today"][v],
            r["all_plays"]["against_court"][v],
            {s: x["against_today"][v]["change"] for s, x in r["by_season"].items()},
            r["unseen_seasons"]["against_today"][v]["change"],
            abs(slope[v] - 1),
            abs(slope["today"] - 1),
        )
        assert not r["rule"][v]["passed"]


def test_logit_preserves_recorded_estimates_and_bounds_endpoints():
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "fixtures/mbb_prediction/pbp_sample_2024.parquet"
    frame = pl.read_parquet(path, columns=["pregame_home_prob", "home_win"]).unique()
    probs = np.concatenate([frame[name].to_numpy() for name in frame.columns])
    assert probs.min() == 0 and probs.max() == 1
    clipped = [min(1 - 1e-6, max(1e-6, p)) for p in probs]
    np.testing.assert_allclose(sd._logit(probs), [math.log(p / (1 - p)) for p in clipped], atol=1e-12, rtol=0)
