"""``mbb_ncaa_pbp_names._split_v1``: the V1 row split, and the mixed-case 2009-10 layout it adds."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_pbp_names import _split_v1

FX = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa" / "order_repairs"


@pytest.mark.parametrize(
    ("desc", "expected"),
    [
        # the mixed-case 2009-10 layout: split at the first event word, normalized like a V2 name
        ("Preston Blackmon made Two Point Jumper", ("PRESTON.BLACKMON", "made Two Point Jumper")),
        ("Kenny Lawson Jr. made Two Point Jumper", ("KENNY.LAWSON", "made Two Point Jumper")),
        ("D.J. Cooper made Layup", ("DJ.COOPER", "made Layup")),
        ("Juan de la Cruz made Layup", ("JUAN.DE.LA.CRUZ", "made Layup")),
        ("Preston Blackmon Enters Game", ("PRESTON.BLACKMON", "Enters Game")),
        # an accented LAST,FIRST name bigballR leaves unsplit: V1, upper-cased
        ("BUSSEY,TRé made Layup", ("TRÉ.BUSSEY", "made Layup")),
        # a suffix where the first name belongs: bigballR reads JR.SMITH, the roster has IVY.SMITH
        ("SMITH,JR,IVY missed Three Point Jumper", ("IVY.SMITH", "missed Three Point Jumper")),
        ("MILLER,JR, TERRELL made Layup", ("TERRELL.MILLER", "made Layup")),
        ("ROBINSON, JR,GALEN made Layup", ("GALEN.ROBINSON", "made Layup")),
        ("Norm Nixon, Jr. made Free Throw", ("NORM.NIXON", "made Free Throw")),
        ("SMITH,JR made Layup", ("JR.SMITH", "made Layup")),  # J.R. Smith
        # a period typed as a comma, on every UNC Asheville page of 2009-10; the box score key is DJ.CUNNIGHAM
        ("D,J. Cunnigham made Layup", ("DJ.CUNNIGHAM", "made Layup")),
        ("D,J. Cunnigham Defensive Rebound", ("DJ.CUNNIGHAM", "Defensive Rebound")),
        # two scorers' shot words, in the vocabulary of every other page
        ("Al Nolen made 2PTR", ("AL.NOLEN", "made Two Point Jumper")),
        ("Al Nolen missed PUTBACK", ("AL.NOLEN", "missed Layup")),
        ("NOLEN,AL made 2PTR", ("AL.NOLEN", "made Two Point Jumper")),  # the same words on 2010-11 pages
        # bigballR's own split, unchanged
        ("BLACKMON,PRESTON made Layup", ("PRESTON.BLACKMON", "made Layup")),
        ("TEAM Turnover", ("TEAM", "Turnover")),
        (" 30 Second Timeout", ("..30", "Second Timeout")),
        ("Team Timeout", (".", "Team Timeout")),
        (" Deadball Rebound", (".", "Deadball Rebound")),
        ("null Enters Game", (".", "null Enters Game")),  # the page's literal null player
        ("Alexis Tucker, freethrow 1of2 made", (".", "Alexis Tucker, freethrow 1of2 made")),  # V2 text
    ],
)
def test_split_v1(desc: str, expected: tuple[str, str]) -> None:
    assert _split_v1(desc) == expected


def test_a_2011_uppercase_v1_page_parses_as_before() -> None:
    # 854919 (MBB 2011, LAST,FIRST V1): the (event_type, event_result, player_1, home_score, away_score) sequence
    # is pinned to its parse before the mixed-case split existed (sdv-py fab872e8c95)
    html = (FX / "pbp_854919.html").read_text(encoding="utf-8")
    df = parse_ncaa_bb_game_pbp(html, "854919", mens=True)
    assert (df.height, df["status"][0], df["shot_value"].is_not_null().sum(), df["player_1"].n_unique()) == (
        354,
        "CLEAN",
        136,
        17,
    )
    seq = df.select("event_type", "event_result", "player_1", "home_score", "away_score").rows()
    assert hashlib.sha256(repr(seq).encode()).hexdigest() == (
        "ac6281b52cc572e8938a3a0f20a0d91a892c12d09f9c8045de5d05dbf4d035a3"
    )
