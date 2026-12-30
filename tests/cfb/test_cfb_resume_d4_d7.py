"""Win / loss quality, luck, capped-margin ratings, dominance and rating intervals on the real 2023 season.

Fixtures (tests/fixtures/cfb_prediction): ``pbp_2023_sample.parquet`` (FBS-vs-FBS plays) -> ``efficiency_ratings``;
``results_2023.parquet`` (every 2023 game, all divisions; no division columns, so FBS = the teams in the pbp sample).
"""

from __future__ import annotations

import datetime
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.stats import norm

from sportsdataverse.cfb.cfb_adjusted_epa import _ADJ_REQUIRED, _prepare
from sportsdataverse.cfb.cfb_prediction_constants import get_constants
from sportsdataverse.cfb.cfb_ratings import efficiency_ratings
from sportsdataverse.cfb.cfb_resume import (
    _MARGIN_CAPS,
    _capped_margin_ratings,
    _fit_strengths,
    _normalize_schedule,
    _reference_ratings,
    _row_mean,
    _resume_core,
    _team_games,
    dominance_ratings,
    rating_intervals,
)

_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_prediction"
_CFG = get_constants("modern")
# Michigan (15-0), Washington (14-1), Iowa (10-4)
_TEAMS = ("130", "264", "2294")


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(_FIX / "pbp_2023_sample.parquet")


@pytest.fixture(scope="module")
def ratings(plays: pl.DataFrame) -> pl.DataFrame:
    return efficiency_ratings(plays).select("team_id", "adj_net")


@pytest.fixture(scope="module")
def schedule(plays: pl.DataFrame) -> pl.DataFrame:
    """The real results with division columns from the FBS-vs-FBS pbp sample's teams."""
    fbs = set(plays["pos_team_id"].cast(pl.Utf8).unique().to_list())
    sched = _normalize_schedule(pl.read_parquet(_FIX / "results_2023.parquet"))
    return sched.with_columns(
        home_division=pl.when(pl.col("home_team_id").is_in(fbs)).then(pl.lit("fbs")).otherwise(pl.lit("fcs")),
        away_division=pl.when(pl.col("away_team_id").is_in(fbs)).then(pl.lit("fbs")).otherwise(pl.lit("fcs")),
    )


@pytest.fixture(scope="module")
def resume(ratings: pl.DataFrame, schedule: pl.DataFrame) -> pl.DataFrame:
    return _resume_core(ratings, schedule, _CFG, 2023)


def _team_probs(ratings, schedule, team, r_ref) -> tuple[np.ndarray, np.ndarray]:
    """Win probability of a team rated ``r_ref`` in each of ``team``'s completed games (written out again) and wins."""
    rmap = dict(zip(ratings["team_id"].to_list(), ratings["adj_net"].to_list(), strict=True))
    p, won = [], []
    for g in schedule.filter((pl.col("home_team_id") == team) | (pl.col("away_team_id") == team)).iter_rows(named=True):
        home = g["home_team_id"] == team
        opp = g["away_team_id"] if home else g["home_team_id"]
        h = 0.0 if g["neutral_site"] else (1.0 if home else -1.0)
        mine, theirs = (g["home_score"], g["away_score"]) if home else (g["away_score"], g["home_score"])
        won.append(mine > theirs)
        r_opp = rmap.get(opp)
        p.append(
            1.0
            if r_opp is None
            else norm.cdf((_CFG.net_points_scale * (r_ref - r_opp) + h * _CFG.hfa_points) / _CFG.margin_sd)
        )
    return np.array(p), np.array(won)


def test_row_mean_keeps_empty_team_and_bootstrap_rows_missing(plays) -> None:
    first_week = plays.filter(pl.col("week") == 1)["EPA"].drop_nulls().head(8).to_numpy().astype(float)
    empty = first_week[:0]
    assert _row_mean(empty).shape == ()
    assert np.isnan(_row_mean(empty))
    missing = np.full_like(first_week, np.nan)
    partial = first_week.copy()
    partial[::2] = np.nan
    samples = np.stack([missing, partial, first_week])
    with np.errstate(divide="raise", invalid="raise"):
        means = _row_mean(samples)
    assert means.shape == (3,) and means.dtype == np.float64
    np.testing.assert_allclose(means, [np.nan, first_week[1::2].mean(), first_week.mean()], rtol=0, atol=1e-15)


def test_win_and_loss_quality_are_the_written_out_sums(ratings, schedule, resume) -> None:
    bubble = _reference_ratings(ratings, schedule)["bubble"]
    for team in _TEAMS:
        p, won = _team_probs(ratings, schedule, team, bubble)
        row = resume.filter(pl.col("team_id") == team).row(0, named=True)
        assert row["win_quality"] == pytest.approx((1.0 - p[won]).sum(), abs=1e-9)
        assert row["loss_quality"] == pytest.approx(p[~won].sum(), abs=1e-9)
    # Washington lost one game (the title game), so its loss quality is that single probability, not 0.
    assert resume.filter(pl.col("team_id") == "264")["loss_quality"].item() > 0.0
    split = resume.select(d=(pl.col("win_quality") - pl.col("loss_quality") - pl.col("wins_above_bubble")).abs().max())
    assert split.item() < 1e-9


def test_expected_wins_and_luck_use_the_team_own_rating(ratings, schedule, resume) -> None:
    rmap = dict(zip(ratings["team_id"].to_list(), ratings["adj_net"].to_list(), strict=True))
    for team in _TEAMS:
        p, won = _team_probs(ratings, schedule, team, rmap[team])
        row = resume.filter(pl.col("team_id") == team).row(0, named=True)
        assert row["expected_wins"] == pytest.approx(p.sum(), abs=1e-9)
        assert row["luck"] == pytest.approx(won.sum() - p.sum(), abs=1e-9)
    unrated = resume.join(ratings, on="team_id", how="anti")
    assert unrated.height > 0 and unrated["expected_wins"].null_count() == unrated.height


def test_capped_margin_ratings_solve_the_clipped_least_squares(schedule) -> None:
    """The normal equations hold: per team and for home field, the clipped residuals sum to zero."""
    cap = 21.0
    rating, hfa = _capped_margin_ratings(schedule, None, cap, fbs_only=True)
    fbs = schedule.filter((pl.col("home_division") == "fbs") & (pl.col("away_division") == "fbs"))
    r = dict(zip(rating["team_id"].to_list(), rating["rating"].to_list(), strict=True))
    g = fbs.with_columns(
        res=(pl.col("home_score") - pl.col("away_score")).cast(pl.Float64).clip(-cap, cap)
        - pl.col("home_team_id").replace_strict(r)
        + pl.col("away_team_id").replace_strict(r)
        - hfa * (~pl.col("neutral_site").fill_null(False)).cast(pl.Float64)
    )
    for team in _TEAMS:
        signed = (
            g.filter(pl.col("home_team_id") == team)["res"].sum()
            - g.filter(pl.col("away_team_id") == team)["res"].sum()
        )
        assert abs(signed) < 1e-8, team
    assert abs(g.filter(pl.col("neutral_site") == False)["res"].sum()) < 1e-8
    assert abs(rating["rating"].mean()) < 1e-9
    assert 1.0 < hfa < 5.0
    # the cap bites: a looser cap moves the ratings
    loose, _ = _capped_margin_ratings(schedule, None, 28.0, fbs_only=True)
    assert (loose["rating"] - rating["rating"]).abs().max() > 0.1


def test_capped_margin_columns(schedule, resume) -> None:
    assert _MARGIN_CAPS == {"pooled": 28.0, "fbs": 28.0}  # tools/validation/cfb_resume_gates.py d6
    pooled, _ = _capped_margin_ratings(schedule, None, _MARGIN_CAPS["pooled"], fbs_only=False)
    assert "fcs" not in pooled["team_id"].to_list()
    fcs_team = schedule.filter(pl.col("away_division") == "fcs")["away_team_id"][0]
    row = resume.filter(pl.col("team_id") == fcs_team)
    assert row["capped_margin_net"].item() is None and row["capped_margin_net_fbs"].item() is None
    rated = resume.drop_nulls("capped_margin_net")
    assert abs(rated["capped_margin_net"].mean()) < 1e-9 and abs(rated["capped_margin_net_fbs"].mean()) < 1e-9
    assert "130" in rated.sort("capped_margin_net", descending=True)["team_id"].head(10).to_list()  # Michigan, 15-0
    assert rated.select(pl.corr("capped_margin_net", "capped_margin_net_fbs")).item() > 0.95
    # the FBS-vs-FCS games count in the pooled fit
    assert (rated["capped_margin_net"] - rated["capped_margin_net_fbs"]).abs().max() > 0.05


def test_capped_margin_pooled_ignores_games_between_non_fbs_teams(schedule) -> None:
    fbs_game = (pl.col("home_division") == "fbs") | (pl.col("away_division") == "fbs")
    assert schedule.filter(~fbs_game).height > 1000  # the real schedule carries every division
    full, hfa = _capped_margin_ratings(schedule, None, 28.0, fbs_only=False)
    some, hfa_some = _capped_margin_ratings(schedule.filter(fbs_game), None, 28.0, fbs_only=False)
    assert full.equals(some) or (full["rating"] - some["rating"]).abs().max() < 1e-9
    assert hfa == pytest.approx(hfa_some, abs=1e-9)


def test_capped_margin_needs_a_linked_schedule(schedule) -> None:
    """On the first Saturday no game links the teams yet: no ratings rather than incomparable groups."""
    first = schedule["date"].min()
    early, hfa = _capped_margin_ratings(schedule, first + datetime.timedelta(days=1), 28.0, fbs_only=True)
    assert early.is_empty() and np.isnan(hfa)


def test_new_columns_respect_as_of_date(ratings, schedule) -> None:
    """Only games before as_of_date count: later results can be rewritten without moving any new column."""
    cut = datetime.date(2023, 10, 1)
    day = pl.col("date")
    flipped = schedule.with_columns(
        home_score=pl.when(day >= cut).then(pl.col("away_score")).otherwise(pl.col("home_score")),
        away_score=pl.when(day >= cut).then(pl.col("home_score")).otherwise(pl.col("away_score")),
    )
    cols = [
        "team_id",
        "win_quality",
        "loss_quality",
        "expected_wins",
        "luck",
        "capped_margin_net",
        "capped_margin_net_fbs",
    ]
    a = _resume_core(ratings, schedule, _CFG, 2023, cut).select(cols).sort("team_id")
    b = _resume_core(ratings, flipped, _CFG, 2023, cut).select(cols).sort("team_id")
    assert a.equals(b)
    full = _resume_core(ratings, schedule, _CFG, 2023).select(cols).sort("team_id")
    assert not a.equals(full)


def test_dominance_ratings(plays, ratings) -> None:
    dom = dominance_ratings(plays)
    clean = _prepare(plays, (*_ADJ_REQUIRED, "wp_before_naive"), None)[1].filter(
        pl.col("wp_before_naive").is_not_null()
    )
    for team in _TEAMS:
        side = pl.concat(
            [
                clean.filter(pl.col("pos_team_id") == team)["wp_before_naive"],
                1.0 - clean.filter(pl.col("def_pos_team_id") == team)["wp_before_naive"],
            ]
        )
        row = dom.filter(pl.col("team_id") == team).row(0, named=True)
        assert row["dominance"] == pytest.approx(side.mean(), abs=1e-12)
        assert row["plays"] == side.len()
    # The schedule adjustment is applied: one game, offense value minus the opponent defense's fitted strength.
    offense, defense = _fit_strengths(clean, "wp_before_naive")
    games = _team_games(clean, offense, defense, "wp_before_naive")
    g = clean.filter(pl.col("pos_team_id") == "130").sort("game_id")
    gid, opp = g["game_id"][0], g["def_pos_team_id"][0]
    want = (
        g.filter(pl.col("game_id") == gid)["wp_before_naive"].mean()
        - defense.filter(pl.col("team_id") == opp)["adjmodelDef"].item()
    )
    got = games.filter((pl.col("game_id") == gid) & (pl.col("team_id") == "130"))["adj_off"].item()
    assert got == pytest.approx(want, abs=1e-12)
    assert defense["adjmodelDef"].std() > 0.01  # strengths are fitted, not a constant
    j = dom.join(ratings, on="team_id")
    assert j.select(pl.corr("adj_dominance", "adj_net")).item() > 0.8
    assert j.select(pl.corr("adj_dominance", "dominance")).item() < 0.95


def test_rating_intervals_warns_experimental(plays) -> None:
    with pytest.warns(UserWarning, match="experimental"):
        rating_intervals(plays, n_boot=20, seed=1)


@pytest.mark.filterwarnings("ignore:rating_intervals is experimental:UserWarning")
def test_rating_intervals(plays, ratings) -> None:
    iv = rating_intervals(plays, n_boot=200, seed=1)
    j = iv.join(ratings, on="team_id", suffix="_eff")
    assert j.height == ratings.height
    assert (j["adj_net"] - j["adj_net_eff"]).abs().max() < 1e-12
    many = iv.filter(pl.col("games") >= 3)
    assert (many["adj_net_lo"] <= many["adj_net"]).all() and (many["adj_net"] <= many["adj_net_hi"]).all()
    assert (many["adj_net_hi"] - many["adj_net_lo"]).min() > 0
    # one or two games: nothing worth resampling, so no interval
    few = iv.filter(pl.col("games") < 3)
    assert few.height > 0 and few["adj_net_lo"].null_count() == few.height == few["adj_net_hi"].null_count()
    assert iv.equals(rating_intervals(plays, n_boot=200, seed=1))
    wide = rating_intervals(plays, n_boot=200, level=0.95, seed=1)
    assert ((wide["adj_net_hi"] - wide["adj_net_lo"]) >= (iv["adj_net_hi"] - iv["adj_net_lo"])).all()
