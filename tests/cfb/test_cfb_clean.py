"""``clean_cfb_pbp`` against cfbfastR's own output on real plays (``tests/fixtures/cfb_season_stats/README.md``)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.cfb import cfb_clean, cfb_pbp, clean_cfb_pbp

FIXTURES = Path(__file__).parents[1] / "fixtures" / "cfb_season_stats"


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    """Plays as the feed typed them, before any cleaning."""
    return pl.read_parquet(FIXTURES / "clean_plays.parquet").with_columns(play_type=pl.col("orig_play_type"))


@pytest.fixture(scope="module")
def expected() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "clean_expected.parquet").sort("rid")


@pytest.fixture(scope="module")
def cleaned(plays: pl.DataFrame) -> pl.DataFrame:
    return clean_cfb_pbp(plays)


def _differences(got: pl.DataFrame, want: pl.DataFrame) -> dict[str, int]:
    """Rows that differ, by column; a missing value equals only a missing value."""
    out = {}
    for name in want.columns:
        a, b = got[name], want[name]
        if b.dtype != pl.String:
            a, b = a.cast(pl.Float64), b.cast(pl.Float64)
        if n := int(a.ne_missing(b).sum()):
            out[name] = n
    return out


def test_matches_cfbfastr_on_every_column(cleaned: pl.DataFrame, expected: pl.DataFrame) -> None:
    got = cleaned.sort("rid")
    assert got["rid"].to_list() == expected["rid"].to_list()
    assert set(expected.columns) <= set(got.columns)
    assert _differences(got, expected) == {}


def test_the_fixture_exercises_the_cleaner(plays: pl.DataFrame, expected: pl.DataFrame) -> None:
    """Equality above means something only if R changed play types and set each flag somewhere."""
    assert int(expected["play_type"].ne_missing(expected["orig_play_type"]).sum()) == 77
    flags = ["touchdown", "safety", "kickoff_onside", "kickoff_tb", "punt_blocked", "punt_tb", "sack", "int", "int_td"]
    flags += ["fumble_vec", "rush_td", "pass_td", "target", "downs_turnover", "turnover_vec", "fg_made"]
    unset = [f for f in flags if not expected[f].cast(pl.Float64).sum()]
    assert unset == []
    assert plays["play_text"].null_count() > 0


def test_keeps_rows_in_order_and_is_idempotent(plays: pl.DataFrame, cleaned: pl.DataFrame) -> None:
    assert cleaned["rid"].to_list() == plays["rid"].to_list()
    again = clean_cfb_pbp(cleaned)
    assert _differences(again, cleaned) == {}


def test_input_is_not_changed_and_pandas_round_trips(plays: pl.DataFrame, cleaned: pl.DataFrame) -> None:
    game = plays.filter(pl.col("game_id") == 401540144)
    before = game.clone()
    out = clean_cfb_pbp(game, return_as_pandas=True)
    assert game.equals(before)
    assert isinstance(out, pd.DataFrame)
    assert pl.from_pandas(out)["play_type"].equals(cleaned.filter(pl.col("game_id") == 401540144)["play_type"])


def test_season_argument_stands_in_for_the_column(plays: pl.DataFrame, cleaned: pl.DataFrame) -> None:
    """The fair-catch touchback starts in 2018, so the season decides a kickoff's flags."""
    rows = plays.filter(pl.col("season") == 2025)
    got = clean_cfb_pbp(rows.drop("season"), season=2025)
    want = cleaned.filter(pl.col("season") == 2025)
    assert got["kickoff_tb"].to_list() == want["kickoff_tb"].to_list()
    early = clean_cfb_pbp(rows.drop("season"), season=2014)
    assert (early["kickoff_tb"].fill_null(0) != got["kickoff_tb"].fill_null(0)).any()


def test_missing_columns_are_named(plays: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match=r"play_text.*yards_to_goal|yards_to_goal.*play_text"):
        clean_cfb_pbp(plays.drop("play_text", "yards_to_goal"))


@pytest.mark.parametrize(
    ("text", "no_play", "flag"),
    [
        (  # Virginia, 2020: one of five such catches cfbfastR's 2014-2026 releases left out
            "Keytaon Thompson pass complete for a SAFETY to Lindell Stone for a loss of 3 yards for a SAFETY"
            " VIRGINIA Penalty, substitution infraction ( Yards) declined",
            False,
            1,
        ),
        (  # Texas-San Antonio, 2015: the holding was the safety
            "Bogenschutz crossing pass complete to Thomas Jr. for 6 yards to the UTSA7 (Elliott), PENALTY UTSA"
            " holding (Anzaldua) 1 yards to the UTSA0, NO PLAY, Team safety, clock 04:25. for a SAFETY",
            True,
            0,
        ),
        (  # made up: the review took the catch away
            "T.Bell pass incomplete short right. SAFETY, clock 03:25. The previous play is under review. PLAY"
            " OVERTURNED. (Original Play: T.Bell pass complete short right to K.Jones for 2 yards loss)",
            False,
            0,
        ),
        ("Garrett Grayson pass incomplete, PENALTY CSU grounding, for a SAFETY", False, 0),
        ("Garrett Grayson sacked by Joe Smith for a loss of 9 yards for a SAFETY", False, 0),
    ],
)
@pytest.mark.parametrize("feed_type", ["Safety", "Pass Reception"])  # the cleaner retypes the second
def test_catch_that_ends_in_a_safety_is_a_completion(
    plays: pl.DataFrame, feed_type: str, text: str, no_play: bool, flag: int
) -> None:
    safety = plays.filter(pl.col("orig_play_type") == "Safety").head(1)
    safety = safety.with_columns(play_type=pl.lit(feed_type), orig_play_type=pl.lit(feed_type))
    one = safety.with_columns(play_text=pl.lit(text), penalty_no_play=pl.lit(no_play))
    row = clean_cfb_pbp(one).row(0, named=True)
    assert [row["completion"], row["pass_attempt"], row["target"]] == [flag] * 3


@pytest.mark.parametrize(
    ("here", "there"),
    [
        ("_REVIEW_TAIL_RE", "_REVIEW_TAIL_RE"),
        ("_REVIEW_NOTE_RE", "_REVIEW_NOTE_RE"),
        ("_PRE_SNAP_FOUL_RE", "_PRE_SNAP_FOUL_RE"),
        ("_PENALTY_TYPED_RUN_RE", "_PENALTY_TYPED_RUN_RE"),
        ("_TRY_TAIL_RE", "_TRY_TAIL_RE"),
        ("_NO_PLAY_RE", "_NO_PLAY_TEXT"),
    ],
)
def test_text_patterns_match_the_espn_processor(here: str, there: str) -> None:
    """Both cleaners port the same R patterns: a fix to one has to reach the other."""
    assert getattr(cfb_clean, here) == getattr(cfb_pbp, there)


def test_missing_original_types_fall_back_to_the_feed(plays: pl.DataFrame, cleaned: pl.DataFrame) -> None:
    without = plays.drop("orig_play_type")
    partial = plays.with_columns(orig_play_type=pl.when(pl.int_range(pl.len()) % 2 == 0).then(pl.col("orig_play_type")))
    for frame in (without, partial):
        assert clean_cfb_pbp(frame).select(cleaned.columns).equals(cleaned)
