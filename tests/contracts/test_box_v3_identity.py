"""Replay the WNBA weekly miss and remove or contradict each identity signal."""

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.validation.box_v3_identity import adjust
from tools.validation.checks.boxscore_parity_sources import stats_v3_box

_FIXTURES = Path(__file__).parent / "fixtures" / "weekly_box_examples"
_HAN = 1629566
_PASS = pl.col("action_id") == 294
_DIRECT = pl.col("person_id") == _HAN
_Capture = tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]


@pytest.fixture(scope="module")
def capture() -> _Capture:
    plays = pl.read_parquet(_FIXTURES / "wnba_stats_pbp.parquet")
    roster = pl.read_parquet(_FIXTURES / "wnba_stats_player_boxscores.parquet")
    return plays, roster, stats_v3_box(plays)[1]


def test_only_unassigned_assist_changes_and_official_totals_are_never_input(capture: _Capture) -> None:
    plays, roster, raw = capture
    assert roster.filter(_DIRECT)["assists"].item() == 1
    assert raw.filter(player_id=_HAN)["ast"].item() == 0
    expected = raw.with_columns(ast=pl.col("ast") + (pl.col("player_id") == _HAN).cast(pl.Int64))
    result = adjust(plays, roster.drop("assists"), raw)
    assert_frame_equal(result, expected)
    assert_frame_equal(adjust(plays, roster.with_columns(assists=pl.lit(99)), raw), expected)
    assert_frame_equal(adjust(plays, roster, result), result)
    # The same person's events in a different game cannot lend or receive evidence.
    other = raw.with_columns(game_id=pl.lit("other"))
    assert_frame_equal(adjust(plays, roster, pl.concat([other, raw])), pl.concat([other, expected]))


def test_require_distinct_direct_shots_on_the_same_team(capture: _Capture) -> None:
    plays, roster, raw = capture
    single = plays.filter(~_DIRECT | (pl.col("action_id") == 74))
    assert_frame_equal(adjust(single, roster, raw), raw)
    duplicate = pl.concat([single, single.filter(_DIRECT)])
    assert_frame_equal(adjust(duplicate, roster, raw), raw)
    foreign = plays.filter(_DIRECT).with_columns(team_id=pl.lit(1611661323, dtype=pl.Int64))
    assert_frame_equal(adjust(pl.concat([single, foreign]), roster, raw), raw)
    wrong = plays.with_columns(description=pl.when(_DIRECT).then(pl.lit("Han 3PT Jump Shot")).otherwise("description"))
    assert_frame_equal(adjust(wrong, roster, raw), raw)


@pytest.mark.parametrize("field", ["first_name", "family_name", "name_i"])
def test_even_a_benched_namesake_vetoes_recovery(capture: _Capture, field: str) -> None:
    plays, roster, raw = capture
    conflict = roster.with_columns(
        pl.when(pl.col("person_id") == 204296).then(pl.lit("Xu")).otherwise(field).alias(field)
    )
    assert_frame_equal(adjust(plays, conflict, raw), raw)
    assert_frame_equal(adjust(plays, roster.drop(field), raw), raw)


@pytest.mark.parametrize("field", ["player_name", "player_name_i", "description"])
def test_other_direct_alias_blocks_double_count(capture: _Capture, field: str) -> None:
    plays, roster, raw = capture
    alias = "Xu REBOUND" if field == "description" else "Xu"
    peer = (pl.col("person_id") == 1627668) & ~_PASS
    changed = plays.with_columns(pl.when(peer).then(pl.lit(alias)).otherwise(field).alias(field))
    assert_frame_equal(adjust(changed, roster, raw), raw)


def test_duplicate_rows_and_missing_identity_are_never_repaired(capture: _Capture) -> None:
    plays, roster, raw = capture
    assert_frame_equal(adjust(plays, roster, raw.drop("ast")), raw.drop("ast"))
    assert_frame_equal(adjust(plays, pl.concat([roster, roster.filter(_DIRECT)]), raw), raw)
    assert_frame_equal(adjust(pl.concat([plays, plays.filter(_PASS)]), roster, raw), raw)
    dup = pl.concat([raw, raw.filter(player_id=_HAN)])
    assert_frame_equal(adjust(plays, roster, dup), dup)


def test_dotted_alias_is_left_to_the_original_reducer(capture: _Capture) -> None:
    plays, roster, _ = capture
    alias = "Xu. Han"
    changed = plays.with_columns(
        description=pl.col("description").str.replace_all("Xu", alias),
        assist_player_name=pl.col("assist_player_name").str.replace_all("Xu", alias),
    )
    roster = roster.with_columns(first_name=pl.when(_DIRECT).then(pl.lit(alias)).otherwise("first_name"))
    raw = stats_v3_box(changed)[1]
    assert raw.filter(player_id=_HAN)["ast"].item() == 1
    assert_frame_equal(adjust(changed, roster, raw), raw)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("is_assisted", False),
        ("is_made_shot", None),
        ("is_missed_shot", True),
        ("is_free_throw", True),
        ("person_id", _HAN),
        ("person_id", 1627673),  # another active player, not the recorded shooter
        ("description", "Stewart REBOUND (Xu 1 AST)"),
        ("person_id", None),
        ("assist_player_name", None),
        ("description", "Stewart 5' Turnaround Jump Shot (25 PTS) (Xu 2 AST)"),
        ("description", "Stewart 5' Turnaround Jump Shot (25 PTS) (Han 1 AST)"),
    ],
)
def test_incomplete_or_contradictory_shots_stay_unassigned(
    capture: _Capture, key: str, value: str | int | bool | None
) -> None:
    plays, roster, raw = capture
    changed = plays.with_columns(pl.when(_PASS).then(pl.lit(value)).otherwise(key).alias(key))
    assert_frame_equal(adjust(changed, roster, raw), raw)
    assert_frame_equal(adjust(plays.drop(key), roster, raw), raw)
