"""LiveStats qualifier flags and foul / turnover subtypes on real stats.ncaa.org pages (MBB + WBB)."""

from __future__ import annotations

import gzip
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_qualifiers import _QUALIFIER_TOKENS, _add_qualifiers
from sportsdataverse.scrape.ncaa.parse import wbb_period_model

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa"
GAMES = {
    "6388769": ("mbb", "2026"),
    "6388905": ("mbb", "2026"),
    "6607173": ("mbb", "2027"),
    "6607592": ("mbb", "2027"),
    "6387146": ("wbb", "2026"),
    "6387150": ("wbb", "2026"),
    "6607281": ("wbb", "2027"),
    "6607283": ("wbb", "2027"),
}


def _parse(game_id: str) -> tuple[str, pl.DataFrame]:
    league, season = GAMES[game_id]
    html = gzip.decompress((FIXTURES / "qualifiers" / f"pbp_{game_id}.html.gz").read_bytes()).decode("utf-8")
    period_model = wbb_period_model(season) if league == "wbb" else (2, 1200, 300)
    return html, parse_ncaa_bb_game_pbp(html, game_id, period_model=period_model)


@pytest.mark.parametrize("game_id", list(GAMES))
def test_flags_match_raw_token_counts(game_id: str) -> None:
    html, df = _parse(game_id)
    desc = df["event_description"].fill_null("")
    for col, token in _QUALIFIER_TOKENS.items():
        if token is None:
            assert df[col].null_count() == df.height, col
            continue
        # every tagged event reaches the frame, and each flagged row is exactly a row carrying the token
        assert df[col].sum() == html.count(token), col
        assert (df[col] == 1).to_list() == desc.str.contains(token, literal=True).to_list(), col


@pytest.mark.parametrize("game_id", list(GAMES))
def test_subtypes_fill_every_tagged_row(game_id: str) -> None:
    _, df = _parse(game_id)
    desc = df["event_description"].fill_null("")
    for col, pattern in (
        ("foul_subtype", ", foul "),
        ("turnover_subtype", ", turnover "),
        ("free_throws_awarded", "[123]freethrow"),
    ):
        assert df[col].is_not_null().to_list() == desc.str.contains(pattern).to_list(), col
    assert set(df.filter(pl.col("foul_subtype").is_not_null())["event_type"]) <= {"Commits Foul", "Team Foul"}
    assert set(df.filter(pl.col("turnover_subtype").is_not_null())["event_type"]) == {"Turnover"}


def test_values_on_known_rows() -> None:
    _, df = _parse("6388769")
    shooting = df.filter(pl.col("event_description").str.contains("foul personal shooting;2freethrow", literal=True))
    assert shooting.height > 0
    assert shooting["foul_subtype"].unique().to_list() == ["personal"]
    assert shooting["free_throws_awarded"].unique().to_list() == [2]
    assert df.schema["points_in_paint"] == pl.Int8 and df.schema["free_throws_awarded"] == pl.Int8
    lostball = df.filter(pl.col("event_description").str.contains(", turnover lostball", literal=True))
    assert lostball.height > 0 and lostball["turnover_subtype"].unique().to_list() == ["lostball"]


def test_v1_rows_leave_flags_null() -> None:
    """A V1 row (``LAST,FIRST made Layup``) carries no vendor tokens: null, not a false 0."""
    df = _add_qualifiers(pl.DataFrame({"event_description": ["DOE,JO made Layup", "Jo Doe, 2pt layup   made", None]}))
    assert df["points_in_paint"].to_list() == [None, 0, None]
    assert df["fast_break"].to_list() == [None, 0, None]
    assert df["foul_subtype"].null_count() == 3
