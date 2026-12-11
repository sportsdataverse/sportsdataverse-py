"""Tests for the WBB season win-probability shim (``wbb_win_prob``)."""

from __future__ import annotations

import pytest
import datetime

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

    monkeypatch.setattr(core, "_load_league_frames", _fake)
    out = build_wbb_season_wp(2024)
    assert seen["league"] == "womens"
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
    monkeypatch.setattr(core, "_load_league_frames", lambda season, league: (pbp, sched, box))
    out = build_wbb_season_wp(2024)
    assert out.height == pbp.height and set(pbp.columns) <= set(out.columns)
    y = out["home_win"].cast(pl.Float64)
    brier_wp = float(((out["home_win_prob"] - y) ** 2).mean())
    brier_pre = float(((out["pregame_home_prob"] - y) ** 2).mean())
    assert brier_wp <= 0.1196 and brier_pre <= 0.1704, (brier_wp, brier_pre)
    assert brier_wp < brier_pre < float(((y.mean() - y) ** 2).mean())
    print("WBB_SEASON_WP_REAL_OK", round(brier_wp, 5), round(brier_pre, 5))


@pytest.mark.filterwarnings(r"ignore:iterative_opponent_adjust\x3a:sportsdataverse.errors.RatingsConvergenceWarning")
@pytest.mark.filterwarnings(r"ignore:raw_game_efficiency\x3a dropped:UserWarning")
def test_a_season_without_turnovers_is_rated_on_the_pace_prior(monkeypatch):
    """NM-0217 (wehoop-wbb-data#37): ESPN's 2004-2008 women's box carries no turnovers under any key, so
    raw_game_efficiency refuses the season and, before the fallback, no WP was published. The real 2006-07
    corpus (tests/fixtures/wbb_prediction/*_2007.parquet) now compiles on the pace prior: every game with an
    as-of rating is flagged ``wp_pace_prior``, the rest take the HFA anchor unflagged, and the rated games'
    pregame Brier beats the HFA anchor on the real results. Observed 2026-12-11: 282 rated of 469 games;
    rated-game pregame Brier 0.1942 vs 0.2330 at the HFA anchor (full season)."""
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
    rated = g.filter(pl.col("wp_pace_prior"))
    assert rated.height >= 250  # observed 282
    # an unflagged game carries the HFA anchor exactly
    assert (g.filter(~pl.col("wp_pace_prior"))["pregame_home_prob"] - hfa).abs().max() < 1e-12
    brier = float(((rated["pregame_home_prob"] - rated["y"]) ** 2).mean())
    brier_hfa = float(((hfa - rated["y"]) ** 2).mean())
    assert brier <= 0.1950 and brier < brier_hfa, (brier, brier_hfa)


def test_pace_prior_poss_replaces_the_box_estimate():
    """raw_game_efficiency(pace_prior_poss=) keeps the 0-turnover games the box estimate drops or refuses and
    rates every team-game on the constant (real 2008-2014 rows, tests/fixtures/wbb_prediction/turnover_key_*)."""
    from pathlib import Path

    from sportsdataverse.mbb.mbb_team_ratings import _normalize_schedule, raw_game_efficiency

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"
    sched = _normalize_schedule(pl.read_parquet(fix / "turnover_key_schedule.parquet")).filter(pl.col("season") == 2008)
    box = pl.read_parquet(fix / "turnover_key_team_box.parquet").filter(pl.col("season") == 2008)
    eff = raw_game_efficiency(sched, box, pace_prior_poss=70.0)
    assert (
        eff["game_id"].n_unique()
        == sched.join(box.select(pl.col("game_id").cast(sched.schema["game_id"])).unique(), on="game_id").height
    )
    assert eff["poss"].unique().to_list() == [70.0]
    pts = eff["off_eff"] * 70.0 / 100.0
    assert pts.is_finite().all() and (pts > 0).all()
