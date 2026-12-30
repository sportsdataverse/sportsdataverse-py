"""Tests for SoS / Quad résumé / WAB (``mbb_strength_of_schedule``)."""

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule


def _ratings() -> pl.DataFrame:
    # team T plus four opponents with known engine ranks
    return pl.DataFrame(
        {
            "season": [2024] * 5,
            "team_id": ["T", "A", "B", "C", "D"],
            "adj_em": [10.0, 25.0, 15.0, 5.0, -5.0],
            "rank": [40, 10, 50, 170, 300],
        }
    )


def _results() -> pl.DataFrame:
    # T: home W vs A(r10)=Q1, home L vs B(r50)=Q2, away W vs C(r170)=Q3
    # (away q3 bound 240), neutral L vs D(r300)=Q4
    return pl.DataFrame(
        {
            "game_id": ["g1", "g2", "g3", "g4"],
            "season": [2024] * 4,
            "home_team_id": ["T", "T", "C", "T"],
            "away_team_id": ["A", "B", "T", "D"],
            "home_score": [80, 70, 60, 65],
            "away_score": [75, 72, 63, 70],
            "neutral_site": [False, False, False, True],
        }
    )


def test_sos_is_mean_opponent_adj_em():
    out = strength_of_schedule(_results(), _ratings())
    t = out.filter(pl.col("team_id") == "T").row(0, named=True)
    assert t["sos"] == pytest.approx((25.0 + 15.0 + 5.0 - 5.0) / 4)


def test_quad_assignment_by_venue():
    out = strength_of_schedule(_results(), _ratings())
    t = out.filter(pl.col("team_id") == "T").row(0, named=True)
    assert (t["quad1_w"], t["quad1_l"]) == (1, 0)  # home vs rank 10
    assert (t["quad2_w"], t["quad2_l"]) == (0, 1)  # home vs rank 50
    assert (t["quad3_w"], t["quad3_l"]) == (1, 0)  # away vs rank 170 (bound 240)
    assert (t["quad4_w"], t["quad4_l"]) == (0, 1)  # neutral vs rank 300


def test_quality_wins_is_q1_plus_q2_wins():
    out = strength_of_schedule(_results(), _ratings())
    t = out.filter(pl.col("team_id") == "T").row(0, named=True)
    assert t["quality_wins"] == 1


def test_sos_rank_descending():
    out = strength_of_schedule(_results(), _ratings())
    hardest = out.sort("sos", descending=True).row(0, named=True)
    assert hardest["sos_rank"] == 1


def test_output_schema_and_empty_input():
    cols = [
        "season",
        "team_id",
        "sos",
        "sos_rank",
        "wab",
        "quad1_w",
        "quad1_l",
        "quad2_w",
        "quad2_l",
        "quad3_w",
        "quad3_l",
        "quad4_w",
        "quad4_l",
        "quality_wins",
    ]
    out = strength_of_schedule(_results(), _ratings())
    assert out.columns == cols
    empty = strength_of_schedule(_results().head(0), _ratings())
    assert empty.columns == cols
    assert empty.height == 0


def test_join_key_dtype_guard_raises():
    bad = _ratings().with_columns(pl.col("team_id").cast(pl.Categorical))
    with pytest.raises(ValueError, match="dtype"):
        strength_of_schedule(_results(), bad)


def test_wab_positive_when_beating_hard_schedule():
    # T sweeps the same 4-game schedule (incl. the rank-10 team) -> above bubble
    sweep = _results().with_columns(
        pl.Series("home_score", [80, 80, 60, 80]),
        pl.Series("away_score", [75, 72, 80, 70]),
    )
    out = strength_of_schedule(sweep, _ratings())
    t = out.filter(pl.col("team_id") == "T").row(0, named=True)
    assert t["wab"] > 0


def test_wab_matches_hand_computed_single_game():
    from scipy.stats import norm

    from sportsdataverse.mbb.mbb_prediction_constants import get_constants

    c = get_constants("mens")
    one = _results().head(1)  # T home W vs A (adj_em 25)
    out = strength_of_schedule(one, _ratings())
    t = out.filter(pl.col("team_id") == "T").row(0, named=True)
    p_bubble = float(norm.cdf((c.em_scale * (c.bubble_adj_em - 25.0) + c.hfa) / c.margin_sd))
    assert t["wab"] == pytest.approx(1.0 - p_bubble)


@pytest.mark.parametrize("score", [0, None])
def test_game_without_a_result_is_ignored(score: int | None) -> None:
    # ESPN ships canceled and postponed games 0-0 (18 men's and 24 women's in 2026): they read as an away win.
    played = _results()
    extra = played.head(1).with_columns(
        pl.lit("g5").alias("game_id"),
        pl.lit(score, dtype=pl.Int64).alias("home_score"),
        pl.lit(score, dtype=pl.Int64).alias("away_score"),
    )
    assert strength_of_schedule(pl.concat([played, extra]), _ratings()).equals(strength_of_schedule(played, _ratings()))


def test_suspended_game_is_ignored() -> None:
    # ESPN 401700685 (women's 2025): suspended at 15-10 and never finished.
    played = _results().with_columns(status_type_completed=pl.lit(True))
    suspended = played.head(1).with_columns(
        game_id=pl.lit("g5"),
        home_score=pl.lit(15, dtype=pl.Int64),
        away_score=pl.lit(10, dtype=pl.Int64),
        status_type_completed=pl.lit(False),
    )
    assert strength_of_schedule(pl.concat([played, suspended]), _ratings()).equals(
        strength_of_schedule(played, _ratings())
    )


def test_prior_season_ratings_cannot_multiply_opponents():
    from pathlib import Path

    from polars.testing import assert_frame_equal

    fixtures = Path(__file__).parents[1] / "fixtures"
    schedule = pl.read_parquet(fixtures / "bb_team_strength/mbb_schedule_2025.parquet")
    ratings = pl.read_parquet(fixtures / "bb_team_strength/mbb_ratings_2025.parquet")
    previous = pl.read_parquet(fixtures / "bb_player_war/mbb_ratings_slice_2014.parquet").with_columns(
        rank=pl.col("adj_em").rank(descending=True)
    )
    columns = ["season", "team_id", "adj_em", "rank"]
    combined = pl.concat([ratings.select(columns), previous.select(columns)], how="vertical_relaxed")
    assert combined["team_id"].is_duplicated().any()
    expected = strength_of_schedule(schedule, ratings)
    assert expected.height == 183
    assert_frame_equal(strength_of_schedule(schedule, combined), expected)
    with pytest.raises(pl.exceptions.ComputeError, match="m:1"):
        strength_of_schedule(schedule, ratings.vstack(ratings.head(1)))
