"""A completed FBS game without plays must be a recorded gap, and a filled gap must be removed.

Fixtures are cut from the public 2024 releases as downloaded on 2026-12-30 (sportsdataverse-data tags
cfb_schedules and espn_cfb_pbp). schedule.csv keeps five games: Ohio State-Iowa (401628504) and North
Carolina-Charlotte (401635537), completed with no plays; Georgia-Georgia Tech (401628439), eight overtimes;
Villanova-Youngstown State (401628580), an FCS game outside the release; and the canceled App State-Liberty
(401640992). plays.csv is Georgia-Georgia Tech from overtime on, five columns.
"""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_play_coverage import STATUSES, coverage_errors, known_gaps

DATA = Path(__file__).parent / "fixtures" / "cfb_play_coverage"
OVERTIME = Path(__file__).parents[1] / "cfb" / "fixtures" / "wp_overtime" / "ot2_2022_2025.csv"
GAMES = [401628439, 401628504, 401628580, 401635537, 401640992]


@pytest.fixture
def released():
    return pl.read_csv(DATA / "schedule.csv"), pl.read_csv(DATA / "plays.csv")


@pytest.fixture
def gaps():
    """The committed listings for the fixture's games."""
    return known_gaps().filter(pl.col("game_id").is_in(GAMES))


def test_recorded_gaps_explain_every_empty_game(released, gaps):
    assert coverage_errors(2024, *released, gaps) == []


def test_an_unlisted_completed_game_without_plays_fails(released, gaps):
    unlisted = gaps.filter(pl.col("game_id") != 401628504)
    assert coverage_errors(2024, *released, unlisted) == ["2024 401628504: completed, no plays, not listed"]


def test_a_filled_or_misplaced_listing_fails(released, gaps):
    empty = gaps.filter(pl.col("game_id") == 401628504)
    filled = empty.with_columns(game_id=pl.lit(401628439, pl.Int64))
    canceled = empty.with_columns(game_id=pl.lit(401640992, pl.Int64))
    assert coverage_errors(2024, *released, pl.concat([gaps, filled, canceled])) == [
        "2024 401628439: listed, but it has plays now",
        "2024 401640992: listed, but not a completed FBS game",
    ]


def test_an_overtime_side_with_a_snap_is_no_longer_a_gap(released, gaps):
    georgia = gaps.filter(pl.col("gap") == "no_second_ot_snap")
    assert georgia["team_id"].to_list() == [61]
    tech = georgia.with_columns(team_id=pl.lit(59, pl.Int64))
    assert coverage_errors(2024, *released, pl.concat([gaps, tech])) == [
        "2024 401628439: team 59 has a second-overtime snap now"
    ]


def test_a_timeout_or_a_penalty_alone_does_not_fill_an_overtime_side(released, gaps):
    schedule, plays = released
    snap = plays.filter((pl.col("period") == 6) & (pl.col("start.pos_team.id") == 59)).head(1)
    georgia = snap.with_columns(pl.lit(61, pl.Int64).alias("start.pos_team.id"))
    rows = [georgia.with_columns(pl.lit(kind).alias("type.text")) for kind in ("Timeout", "Penalty")]
    assert coverage_errors(2024, schedule, pl.concat([plays, *rows]), gaps) == []
    assert coverage_errors(2024, schedule, pl.concat([plays, georgia]), gaps) == [
        "2024 401628439: team 61 has a second-overtime snap now"
    ]


def test_every_missing_overtime_side_of_the_replay_audit_is_recorded():
    audit = pl.read_csv(OVERTIME)
    missing = {
        (row["season"], row["game"], row[side])
        for row in audit.iter_rows(named=True)
        for side in ("home", "away")
        if row[f"{side}_opening_id"] is None
    }
    sides = known_gaps().filter(pl.col("gap") == "no_second_ot_snap")
    assert set(sides.select("season", "game_id", "team_id").iter_rows()) == missing
    assert set(sides["status"]) == STATUSES["no_second_ot_snap"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"game_id": pl.lit(401628504)}, "twice"),
        ({"status": pl.lit("no_source")}, "unknown gap"),
        ({"evidence": pl.lit(None, pl.String)}, "needs evidence"),
    ],
)
def test_the_list_refuses_repeats_and_unexplained_statuses(tmp_path, change, message):
    rows = known_gaps().filter(pl.col("game_id").is_in([401628504, 401628396]))
    path = tmp_path / "gaps.csv"
    rows.with_columns(**change).write_csv(path)
    with pytest.raises(ValueError, match=message):
        known_gaps(path)
