"""Tests for the WBB season win-probability shim (``wbb_win_prob``)."""

from __future__ import annotations

import pytest
import datetime
import warnings

import polars as pl

import sportsdataverse.mbb.mbb_win_prob as core
from sportsdataverse.wbb.wbb_win_prob import build_wbb_season_wp

# synthetic play-by-play frames here carry no type_text / scoring_play / shooting_play, so the college
# possession input is unknown on every play; the warning is asserted in
# tests/mbb/test_mbb_home_possession.py::test_missing_play_columns_read_as_unknown
pytestmark = pytest.mark.filterwarnings(r"ignore:home_possession\x3a no:UserWarning")

_D = datetime.date(2024, 1, 1)


def _frames():
    """One completed game (no prior -> fallback anchor) in the loader schemas."""
    pbp = pl.DataFrame(
        {
            "game_id": [5, 5],
            "game_play_number": [1, 2],
            "home_score": [0, 60],
            "away_score": [0, 55],
            "start_game_seconds_remaining": [2400, 30],
            "team_id": [1, 2],
            "home_team_id": [1, 1],
        },
        schema_overrides={
            c: pl.Int32
            for c in (
                "game_id",
                "game_play_number",
                "home_score",
                "away_score",
                "start_game_seconds_remaining",
                "team_id",
                "home_team_id",
            )
        },
    )
    schedule = pl.DataFrame(
        {
            "game_id": [5],
            "season": [2024],
            "date": [_D],
            "home_team_id": [1],
            "away_team_id": [2],
            "home_score": [60],
            "away_score": [55],
            "neutral_site": [False],
        },
        schema_overrides={
            c: pl.Int32 for c in ("game_id", "season", "home_team_id", "away_team_id", "home_score", "away_score")
        },
    )
    team_box = pl.DataFrame(
        {
            "game_id": [5, 5],
            "season": [2024, 2024],
            "game_date": [_D, _D],
            "team_id": [1, 2],
            "field_goals_attempted": [60.0, 58.0],
            "offensive_rebounds": [10.0, 9.0],
            "turnovers": [12.0, 13.0],
            "free_throws_attempted": [20.0, 18.0],
            "team_score": [60.0, 55.0],
        },
        schema_overrides={c: pl.Int32 for c in ("game_id", "season", "team_id")},
    )
    return pbp, schedule, team_box


def test_delegates_with_womens_league(monkeypatch):
    seen = {}

    def _fake(season, league):
        seen["league"] = league
        return _frames()

    def _projections(season, schedule, team_box, *, league):
        seen["anchor"] = (season, league)
        return None

    monkeypatch.setattr(core, "_load_league_frames", _fake)
    monkeypatch.setattr(core, "_season_projections", _projections)
    out = build_wbb_season_wp(2024)
    assert seen == {"league": "womens", "anchor": (2024, "womens")}
    assert set(core._WP_COLS).issubset(out.columns)
    assert out.schema["home_win_prob"] == pl.Float64


# The slice's first two weekly as-of solves (441 of 441 and 447 of 475 teams) stop at the solver's cap with
# adj_net still moving, which warns RatingsConvergenceWarning;
# tests/common/test_ratings_iterative.py::test_cap_with_adj_net_still_moving_warns asserts that warning. None of
# the 400 scored games (from 2023-12-03) takes its pregame probability from those two cutoffs.
@pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)
def test_real_season_slice_compiles_and_scores_against_real_outcomes(monkeypatch):
    """supp-013: build_wbb_season_wp compiles the committed real 2023-24 corpus
    (tests/fixtures/wbb_prediction/: the first 400 games of pbp_sample_2024, every 25th play, with the
    full results_2024 + team_box_2024), scored against each game's real result. Observed 2026-10-11:
    Brier in-game 0.11951, pregame 0.17037, base rate 0.24472; floors rounded to the safe side.
    The 2026-11 refit booster: in-game 0.11885."""
    from pathlib import Path

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    pbp = pl.read_parquet(fix / "pbp_sample_2024.parquet")
    pbp = pbp.filter(pl.col("game_id").is_in(pbp["game_id"].unique().sort()[:400].implode())).with_columns(
        pl.int_range(pl.len())
        .over("game_id", order_by=-pl.col("start_game_seconds_remaining"))
        .alias("game_play_number")
    )
    sched, box = pl.read_parquet(fix / "results_2024.parquet"), pl.read_parquet(fix / "team_box_2024.parquet")
    prior = pl.read_parquet(fix / "preseason_prior_2024.parquet")
    monkeypatch.setattr(core, "_load_league_frames", lambda season, league: (pbp, sched, box))
    monkeypatch.setattr(core, "load_preseason_prior", lambda season, schedule, *, league: prior)
    out = build_wbb_season_wp(2024, pregame="weekly")
    assert out.height == pbp.height and set(pbp.columns) <= set(out.columns)
    y = out["home_win"].cast(pl.Float64)
    brier_wp = float(((out["home_win_prob"] - y) ** 2).mean())
    brier_pre = float(((out["pregame_home_prob"] - y) ** 2).mean())
    assert brier_wp <= 0.1196 and brier_pre <= 0.1704, (brier_wp, brier_pre)
    assert brier_wp < brier_pre < float(((y.mean() - y) ** 2).mean())
    print("WBB_SEASON_WP_REAL_OK", round(brier_wp, 5), round(brier_pre, 5))
    # the default anchor, the prior-blended projection, on the same games. Observed 2026-12-27: pregame 0.16929,
    # in-game 0.11932. These games are from December 3 on, where the two anchors are nearly the same number, so the
    # in-game difference is noise; test_projection_anchor_fixes_the_early_season_over_confidence is where they part.
    default = build_wbb_season_wp(2024)
    assert default.columns == out.columns and default.drop(core._WP_COLS).equals(out.drop(core._WP_COLS))
    d_wp = float(((default["home_win_prob"] - y) ** 2).mean())
    d_pre = float(((default["pregame_home_prob"] - y) ** 2).mean())
    print("WBB_SEASON_WP_DEFAULT", round(d_wp, 5), round(d_pre, 5))
    assert d_wp <= 0.1194 and d_pre <= 0.1693 and d_pre < brier_pre, (d_wp, d_pre)


@pytest.mark.filterwarnings(r"ignore:iterative_opponent_adjust\x3a:sportsdataverse.errors.RatingsConvergenceWarning")
def test_projection_anchor_fixes_the_early_season_over_confidence():
    """Why the projection is the default: with a team under five games the weekly anchor is far too sure of itself.

    Observed 2026-12-27 on 622 real 2023-24 games: Brier 0.1357 with the projection, 0.1761 with the weekly anchor.
    """
    from pathlib import Path

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    sched, box, prior = (pl.read_parquet(fix / f"{n}_2024.parquet") for n in ("results", "team_box", "preseason_prior"))
    proj = core.college_pregame_projections(sched, box, league="womens", prior=prior)
    g = (
        proj.filter(pl.min_horizontal("home_games", "away_games") < 5)
        .select(pl.col("game_id").cast(pl.Utf8), "rated_home_prob")
        .join(core._pregame_probs(sched, box, league="womens"), on="game_id")
        .join(sched.select("game_id", y=(pl.col("home_score") > pl.col("away_score")).cast(pl.Float64)), on="game_id")
        .drop_nulls()
    )
    brier = {c: float(((g[c] - g["y"]) ** 2).mean()) for c in ("rated_home_prob", "pregame_home_prob")}
    assert g.height > 400
    assert brier["rated_home_prob"] < brier["pregame_home_prob"] - 0.02, brier


def _calibration_slope(p, y) -> float:
    """Slope of the logistic recalibration ``y ~ a + b * logit(p)`` (1.0 = calibrated, < 1 = overconfident)."""
    import numpy as np

    x = np.log(p / (1 - p))
    design = np.c_[np.ones_like(x), x]
    beta = np.zeros(2)
    for _ in range(50):  # IRLS; converges in a handful of steps on these sizes
        mu = 1 / (1 + np.exp(-design @ beta))
        w = mu * (1 - mu)
        beta += np.linalg.solve(design.T @ (design * w[:, None]), design.T @ (y - mu))
    return float(beta[1])


@pytest.mark.filterwarnings(r"ignore:iterative_opponent_adjust\x3a:sportsdataverse.errors.RatingsConvergenceWarning")
def test_a_season_without_turnovers_is_rated_on_the_pace_prior(monkeypatch):
    """NM-0217 (wehoop-wbb-data#37): ESPN's 2004-2008 women's box carries no turnovers under any key, so
    raw_game_efficiency refuses the season and, before the fallback, no WP was published. The real 2006-07
    corpus (tests/fixtures/wbb_prediction/*_2007.parquet) now compiles on the pace prior, rated from the
    schedule's final scores: every game with an as-of rating is flagged ``wp_pace_prior``, the rest take the
    HFA anchor unflagged, and the rated games' pregame probabilities beat the HFA anchor on the real results
    and are calibrated. Observed 2026-12-11: 464 rated of 469 games; Brier 0.1445 vs 0.2329 at the HFA anchor;
    calibration slope 1.17; mean prediction 0.640 vs a 0.642 home win rate. The gates below were set from those
    values; never lower one to make the test pass."""
    from pathlib import Path

    from sportsdataverse.errors import InsufficientInputError
    from sportsdataverse.mbb.mbb_game_predict import predict_margin, win_prob_from_margin
    from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    pbp = pl.read_parquet(fix / "pbp_sample_2007.parquet")
    sched, box = pl.read_parquet(fix / "results_2007.parquet"), pl.read_parquet(fix / "team_box_2007.parquet")
    with pytest.raises(InsufficientInputError):  # the box estimate still refuses the season
        raw_game_efficiency(sched, box)

    monkeypatch.setattr(core, "_load_league_frames", lambda season, league: (pbp, sched, box))
    out = build_wbb_season_wp(2007)
    assert out.height == pbp.height and out.schema["wp_pace_prior"] == pl.Boolean
    # the projection reads the box estimate, so these seasons keep the pace-prior anchor either way
    monkeypatch.setattr(core, "college_pregame_projections", lambda *a, **k: pytest.fail("projection read"))
    assert build_wbb_season_wp(2007, pregame="weekly").equals(out)
    assert out["home_win_prob"].is_not_null().all() and out["home_win_prob"].is_finite().all()
    g = (
        out.group_by("game_id")
        .agg(
            pl.col("pregame_home_prob").first(),
            pl.col("wp_pace_prior").first(),
            pl.col("wp_pace_prior").n_unique().alias("flag_values"),
        )
        .join(
            sched.select(
                pl.col("game_id").cast(out.schema["game_id"]),
                (pl.col("home_score") > pl.col("away_score")).cast(pl.Float64).alias("y"),
            ),
            on="game_id",
        )
    )
    assert g["flag_values"].max() == 1  # one flag per game
    hfa = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False, league="womens"), league="womens")
    rated = g.filter(pl.col("wp_pace_prior") == True)
    assert 440 <= rated.height < g.height  # observed 464 of 469: the opening week has no as-of rating
    # an unflagged game carries the HFA anchor exactly
    assert (g.filter(pl.col("wp_pace_prior") == False)["pregame_home_prob"] - hfa).abs().max() < 1e-12
    p, y = rated["pregame_home_prob"].to_numpy(), rated["y"].to_numpy()
    brier, brier_hfa = float(((p - y) ** 2).mean()), float(((hfa - y) ** 2).mean())
    assert brier <= 0.150 and brier < brier_hfa, (brier, brier_hfa)
    assert 0.8 <= _calibration_slope(p, y) <= 1.5
    assert abs(p.mean() - y.mean()) <= 0.03


def test_pace_prior_rates_every_scheduled_game_from_its_final_score():
    """raw_game_efficiency(pace_prior_poss=) reads the schedule's final scores, not the box: every completed
    game of the real 2006-07 schedule yields both team-games at the constant, even with no box at all."""
    from pathlib import Path

    from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    sched = pl.read_parquet(fix / "results_2007.parquet")
    eff = raw_game_efficiency(sched, pl.DataFrame(), pace_prior_poss=70.0)
    done = sched.filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    assert eff.height == 2 * done.height and eff["game_id"].n_unique() == done.height
    assert eff["poss"].unique().to_list() == [70.0]
    home = eff.filter(pl.col("is_home") == True).join(
        done.select(pl.col("game_id").cast(pl.Utf8), "home_score", "away_score"), on="game_id"
    )
    assert ((home["off_eff"] * 0.7 - home["home_score"]).abs().max()) < 1e-9
    assert ((home["def_eff"] * 0.7 - home["away_score"]).abs().max()) < 1e-9


def test_pace_prior_is_womens_and_pre_2009_only():
    """The men's box always carries turnovers, and a women's season after ESPN's known 2004-2008 gap that loses
    its turnovers is a feed regression: both must still raise, not fall back silently."""
    from pathlib import Path

    from sportsdataverse.errors import InsufficientInputError

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    pbp = pl.read_parquet(fix / "pbp_sample_2007.parquet")
    sched, box = pl.read_parquet(fix / "results_2007.parquet"), pl.read_parquet(fix / "team_box_2007.parquet")
    assert core._pace_prior_poss(sched, box, league="womens") is not None
    assert core._pace_prior_poss(sched, box, league="mens") is None
    assert core._pace_prior_poss(sched.with_columns(pl.lit(2008).alias("season")), box, league="womens") is not None
    assert core._pace_prior_poss(sched.with_columns(pl.lit(2009).alias("season")), box, league="womens") is None
    assert (
        core._pace_prior_poss(sched.with_columns(pl.lit(None, pl.Int64).alias("season")), box, league="womens")
        is not None
    )
    from sportsdataverse.mbb.mbb_team_ratings import _NoTurnoversError

    assert issubclass(_NoTurnoversError, InsufficientInputError)
    for league, s in (("mens", sched), ("womens", sched.with_columns(pl.lit(2020).alias("season")))):
        with pytest.raises(_NoTurnoversError), warnings.catch_warnings():
            warnings.simplefilter("ignore")
            core._compile_season_wp(pbp, s, box, league=league)


def test_pace_prior_rates_only_finished_games():
    """A postponed game can sit in the schedule at 0-0; the pace prior must not rate it as a tie."""
    from pathlib import Path

    from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    sched = pl.read_parquet(fix / "results_2007.parquet")
    box = pl.read_parquet(fix / "team_box_2007.parquet")
    played = raw_game_efficiency(sched, box, pace_prior_poss=70.0)
    tied = sched.head(3).with_columns(pl.lit(0).alias("home_score"), pl.lit(0).alias("away_score"))
    out = raw_game_efficiency(sched.slice(3).vstack(tied.cast(sched.schema)), box, pace_prior_poss=70.0)
    assert out.height == played.height - 6  # both sides of the three games are gone
    unfinished = sched.with_columns((pl.int_range(pl.len()) >= 3).alias("status_type_completed"))
    assert raw_game_efficiency(unfinished, box, pace_prior_poss=70.0).height == played.height - 6


@pytest.mark.filterwarnings(r"ignore:iterative_opponent_adjust\x3a:sportsdataverse.errors.RatingsConvergenceWarning")
def test_pace_prior_ratings_are_as_of():
    """Leakage guard for the schedule-score path: changing the final score of every game played on or after a
    mid-season week cutoff W must leave the pregame probability of every game in weeks up to W unchanged, and
    must move some later game's (so the check is not vacuous). Goes red if the weekly fit reads ``date <= cutoff``
    or the full-season results instead of the as-of slice."""
    from pathlib import Path

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    sched, box = pl.read_parquet(fix / "results_2007.parquet"), pl.read_parquet(fix / "team_box_2007.parquet")
    pace = core._pace_prior_poss(sched, box, league="womens")
    assert pace is not None
    weeks = sched["date"].dt.truncate("1w").unique().sort()
    cut = weeks[weeks.len() // 2]
    late = pl.col("date") >= cut
    bumped = (
        sched.with_row_index("_i")
        .with_columns(
            pl.when(late)
            .then(pl.col("home_score") + 1 + pl.col("_i") % 7)
            .otherwise(pl.col("home_score"))
            .alias("home_score")
        )
        .drop("_i")
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        a = core._pregame_probs(sched, box, league="womens", pace_prior_poss=pace)
        b = core._pregame_probs(bumped, box, league="womens", pace_prior_poss=pace)
    when = sched.select(pl.col("game_id").cast(pl.Utf8), pl.col("date").dt.truncate("1w").alias("week"))
    both = a.join(b, on="game_id", suffix="_b").join(when, on="game_id")
    upto = both.filter(pl.col("week") <= cut)
    assert upto.height > 50
    assert (upto["pregame_home_prob"] - upto["pregame_home_prob_b"]).abs().max() == 0.0
    after = both.filter(pl.col("week") > cut)
    assert (after["pregame_home_prob"] - after["pregame_home_prob_b"]).abs().max() > 0.01
