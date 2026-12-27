"""The college rating ideas test (``tools/models/mbb_prediction/rating_ideas.py``, ACC-2026-0467).

Real games only: the women's 2024-25 season through December 15 (``tests/fixtures/cbb_rating_ideas``) and the
committed 2024 and 2025 schedules and boxes. The committed result files are checked against the written pass rule.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mbb.mbb_college_season import college_teams, split_season
from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR, get_constants
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, preseason_prior, raw_game_efficiency
from tools.models.mbb_prediction import rating_ideas as ri

FIX = Path(__file__).resolve().parents[1] / "fixtures"
pytestmark = pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return pl.read_parquet(FIX / "cbb_rating_ideas" / "wbb_games_2025.parquet")


@pytest.fixture(scope="module")
def shots(games):
    names = sorted(games["opp_team_id"].unique().to_list())
    code = {t: i for i, t in enumerate(names)}
    shooter = np.array([code[t] for t in games["opp_team_id"].to_list()])
    return games["opp_tpa"].to_numpy(), games["opp_tpm"].to_numpy(), shooter, len(names)


def test_solve_is_the_shipped_adjustment_with_its_prior(games):
    """Same ratings as ``adjust_efficiency`` to 1e-9, for every team, with last season's prior blended in."""
    sched = {y: pl.read_parquet(FIX / "bb_college_season" / f"wbb_schedule_{y}.parquet") for y in (2024, 2025)}
    teams = {y: college_teams(s) for y, s in sched.items()}
    last = raw_game_efficiency(
        split_season(sched[2024])[0], pl.read_parquet(FIX / "wbb_prediction" / "team_box_2024.parquet")
    )
    prior = preseason_prior(last, teams[2025], teams[2024], league="womens")
    weight = PRESEASON_PRIOR["womens"].weight
    shipped = adjust_efficiency(games, league="womens", prior=prior, prior_weight=weight)

    ids = sorted({*games["team_id"], *games["opp_team_id"], *prior["team_id"]})
    code = {t: i for i, t in enumerate(ids)}
    w, po, pd_ = np.zeros(len(ids)), np.zeros(len(ids)), np.zeros(len(ids))
    for t, o, d in prior.select("team_id", "off_dev", "def_dev").iter_rows():
        w[code[t]], po[code[t]], pd_[code[t]] = weight, o, d
    half = get_constants("womens").hfa / 2.0
    home, neutral = games["is_home"].to_numpy(), games["neutral_site"].to_numpy()
    o, d = ri.solve(
        np.array([code[t] for t in games["team_id"]]),
        np.array([code[t] for t in games["opp_team_id"]]),
        games["off_eff"].to_numpy(),
        games["def_eff"].to_numpy(),
        np.where(neutral, 0.0, np.where(home, half, -half)),
        w,
        po,
        pd_,
        float(prior["prior_avg"][0]),
    )
    at = [code[t] for t in shipped["team_id"]]
    assert shipped.height > 360
    np.testing.assert_allclose(o[at], shipped["adj_o"].to_numpy(), atol=1e-9)
    np.testing.assert_allclose(d[at], shipped["adj_d"].to_numpy(), atol=1e-9)


def test_expected_threes_leave_the_game_itself_out(shots):
    """The expected rate is the shooter's in its other games, shrunk toward the league's: checked by hand on 50 rows."""
    tpa, tpm, shooter, n = shots
    k = 334.1
    shift = ri.luck_shift(tpa, tpm, shooter, n, k)
    league = tpm.sum() / tpa.sum()
    for i in range(0, len(tpa), len(tpa) // 50):
        other = (shooter == shooter[i]) & (np.arange(len(tpa)) != i)
        rate = (tpm[other].sum() + k * league) / (tpa[other].sum() + k)
        assert shift[i] == pytest.approx(3.0 * (tpa[i] * rate - tpm[i]), abs=1e-9)
    # luck evens out: the average change to what a defense allowed is a small part of its typical size
    assert abs(shift.mean()) < 0.05 * np.abs(shift).mean()


def test_a_game_without_three_point_counts_is_left_alone(shots):
    tpa, tpm, shooter, n = shots
    lost = np.where(np.arange(len(tpa)) % 7 == 0, np.nan, tpa)
    shift = ri.luck_shift(lost, tpm, shooter, n, 334.1)
    assert (shift[::7] == 0).all() and np.isfinite(shift).all()
    assert (ri.luck_shift(np.full(len(tpa), np.nan), tpm, shooter, n, 334.1) == 0).all()


@pytest.mark.parametrize("line", ri.LINES)
def test_half_the_margin_past_the_line_goes(games, line):
    pts, opp = games["pts"].to_numpy(), games["opp_pts"].to_numpy()
    a, b = ri.halved_margin(pts, opp, float(line))
    margin, now = pts - opp, a - b
    np.testing.assert_allclose(a + b, pts + opp)
    close = np.abs(margin) <= line
    assert close.any() and (~close).any()
    np.testing.assert_allclose(now[close], margin[close])
    np.testing.assert_allclose(np.abs(now[~close]), line + (np.abs(margin[~close]) - line) / 2.0)
    assert (np.sign(now) == np.sign(margin)).all()


# ---------------------------------------------------------------- the committed result


def _read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_the_choices_follow_the_fit_seasons_only():
    frozen = _read(ri.FROZEN)
    assert not set(frozen["fit_seasons"]) & {2021, *ri.CHECK}
    for lg in ri.LEAGUES:
        for idea in frozen[lg]["ideas"].values():
            change = {name: v["change"] for name, v in idea["chained"].items()}
            assert idea["chosen"] == min(change, key=lambda name: change[name])


def test_the_verdicts_follow_the_written_rule():
    """B and C failed the check. A passed it, but with A in every rating the 2025 NET gate fails: nothing is adopted."""
    frozen, checked, net = _read(ri.FROZEN), _read(ri.CHECKED), _read(ri.NET)
    passed = {}
    for lg in ri.LEAGUES:
        for name, r in checked[lg]["ideas"].items():
            assert r["version"] == frozen[lg]["ideas"][name]["chosen"]
            assert r["range"][1] == pytest.approx(r["change"] + ri.Z99 * r["se"], abs=3e-6)
            passed[lg, name] = (
                r["range"][1] < 0
                and max(r["by_season"].values()) <= ri.MAX_SEASON_LOSS
                and r["margin_mae_change"] <= ri.MAX_MAE_LOSS
            )
            assert passed[lg, name] == r["passed"]
        assert net[lg]["2024"]["passed"] and not net[lg]["2025"]["passed"]
        assert all(v["passed"] == (v["idea_a"] >= v["gate"]) for v in net[lg].values())
    assert {key for key, ok in passed.items() if ok} == {("mbb", "A"), ("wbb", "A")}


def test_todays_settings_beat_the_plain_season_margin():
    """The ratings' first comparison with a simpler method: raw margin per 100, with its own fitted scale."""
    checked = _read(ri.CHECKED)
    for lg in ri.LEAGUES:
        r = checked[lg]["raw_against_today"]
        assert r["range"][0] > 0.05 and min(r["by_season"].values()) > 0.05
