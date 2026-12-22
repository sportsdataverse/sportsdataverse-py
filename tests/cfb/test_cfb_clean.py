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
