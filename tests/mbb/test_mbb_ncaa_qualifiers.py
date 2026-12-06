"""LiveStats qualifier flags and foul / turnover subtypes on real stats.ncaa.org pages (MBB + WBB)."""

from __future__ import annotations

import gzip
import re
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
        if token is None:  # in_penalty: no vendor token; the builder fills it from the team-foul count
            assert df.filter(pl.col("is_foul") != True)[col].null_count() == df.filter(pl.col("is_foul") != True).height
            continue
        # every tagged event reaches the frame, and each flagged row is exactly a row carrying the token
        assert df[col].sum() == html.count(token), col
        assert (df[col] == 1).to_list() == desc.str.contains(token, literal=True).to_list(), col


@pytest.mark.parametrize("game_id", list(GAMES))
def test_subtypes_fill_every_tagged_row(game_id: str) -> None:
    html, df = _parse(game_id)
    # counted on the raw page (``<b>Jo Doe,</b> foul personal``), independent of the parser's patterns
    assert df["foul_subtype"].is_not_null().sum() == len(re.findall(r",(?:</b>)? foul ", html))
    assert df["turnover_subtype"].is_not_null().sum() == len(re.findall(r",(?:</b>)? turnover ", html))
    assert df["free_throws_awarded"].is_not_null().sum() == sum(html.count(f"{n}freethrow") for n in "123")
    assert set(df.filter(pl.col("foul_subtype").is_not_null())["event_type"]) <= {"Commits Foul", "Team Foul"}
    assert set(df.filter(pl.col("turnover_subtype").is_not_null())["event_type"]) == {"Turnover"}
    assert set(df.filter(pl.col("free_throws_awarded").is_not_null())["event_type"]) == {"Commits Foul"}


@pytest.mark.parametrize("game_id", list(GAMES))
def test_foul_descriptor_matches_raw_qualifiers(game_id: str) -> None:
    html, df = _parse(game_id)
    want = []
    for rest in re.findall(r",(?:</b>)? foul [a-z0-9]+([^<]*)<", html):
        toks = [t.lower() for t in re.split(r"[ ;]+", rest.strip()) if t and t not in {"Technical"}]
        toks = [t for t in toks if t not in {"1freethrow", "2freethrow", "3freethrow"}]
        if toks:
            want.append(";".join(toks))
    assert sorted(df["foul_descriptor"].drop_nulls().to_list()) == sorted(want)
    assert df.filter(pl.col("foul_descriptor").is_not_null() & pl.col("foul_subtype").is_null()).height == 0


def test_values_on_known_rows() -> None:
    _, df = _parse("6388769")
    shooting = df.filter(pl.col("event_description").str.contains("foul personal shooting;2freethrow", literal=True))
    assert shooting.height > 0
    assert shooting["foul_subtype"].unique().to_list() == ["personal"]
    assert shooting["free_throws_awarded"].unique().to_list() == [2]
    assert df.schema["points_in_paint"] == pl.Int8 and df.schema["free_throws_awarded"] == pl.Int8
    lostball = df.filter(pl.col("event_description").str.contains(", turnover lostball", literal=True))
    assert lostball.height > 0 and lostball["turnover_subtype"].unique().to_list() == ["lostball"]


@pytest.mark.parametrize("game_id", ["1107641", "514736"])  # 2009-10 and 2014-15 pre-LiveStats pages
def test_v1_pages_leave_every_column_null(game_id: str) -> None:
    """A V1 page (``WEST,NICOLAS missed Layup``) carries no vendor tokens: null, not a false 0."""
    html = gzip.decompress((FIXTURES / "qualifiers" / f"pbp_{game_id}.html.gz").read_bytes()).decode("utf-8")
    df = parse_ncaa_bb_game_pbp(html, game_id)
    assert df.height > 400
    # in_penalty is counted from the fouls (the game-state rules), not read from a token, so a V1 page has it too
    tokens = [c for c, t in _QUALIFIER_TOKENS.items() if t is not None]
    for col in [*tokens, "foul_subtype", "foul_descriptor", "turnover_subtype", "free_throws_awarded"]:
        assert df[col].null_count() == df.height, col


def test_null_description_stays_null() -> None:
    df = _add_qualifiers(pl.DataFrame({"event_description": ["Jo Doe, 2pt layup   made", None]}))
    assert df["points_in_paint"].to_list() == [0, None]


def test_foul_descriptor_on_glued_technical() -> None:
    """The vendor writes ``foul benchTechnical classa;2freethrow;`` with no space (seen on 2025-26 pages)."""
    df = _add_qualifiers(
        pl.DataFrame(
            {
                "event_description": [
                    "Team, foul benchTechnical classa;2freethrow;",
                    "Jo Doe, foul personal looseball;oneandone;",
                    "Jo Doe, foul offensive",
                ]
            }
        )
    )
    assert df["foul_subtype"].to_list() == ["bench", "personal", "offensive"]
    assert df["foul_descriptor"].to_list() == ["classa", "looseball;oneandone", None]
    assert df["free_throws_awarded"].to_list() == [2, None, None]
