"""``parse_ncaa_bb_game_pbp`` on 2009-10 pages with spellings and layouts no later season uses.

Real pages only (``tests/fixtures/ncaa/order_repairs/README.md``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_player_stats

FX = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa" / "order_repairs"


def _parse(contest: str, **kw: Any) -> pl.DataFrame:
    # both leagues played halves in 2009-10, the default period model
    html = (FX / f"pbp_{contest}.html").read_text(encoding="utf-8")
    return parse_ncaa_bb_game_pbp(html, contest, order_repairs=True, **kw)


def _assisted(df: pl.DataFrame, passer: str) -> list[tuple]:
    return df.filter(pl.col("player_2") == passer).select("clock", "event_team", "player_1", "event_type").rows()


@pytest.mark.parametrize(
    ("contest", "final", "periods"),
    [("1114662", (73, 62), 2), ("1120072", (114, 97), 2), ("1343453", (75, 71), 3)],
)
def test_rebuilds_to_the_line_score(contest: str, final: tuple[int, int], periods: int) -> None:
    df = _parse(contest)
    assert (df["home_score_rebuilt"][-1], df["away_score_rebuilt"][-1]) == final
    assert df["score_source"].unique().to_list() == ["rebuilt"]
    assert df["period"].max() == periods
    assert df["game_seconds"].is_sorted()


def test_shot_words_and_one_digit_minutes() -> None:
    df = _parse("1114662")
    raw = df.filter(pl.col("event_description").str.contains("2PTR|PUTBACK"))
    assert raw.height > 0
    assert set(raw["event_type"]) == {"Two Point Jumper", "Layup"}
    assert df["clock"].str.len_chars().unique().to_list() == [5]
    # "9:07" in the first half is 10:53 into the game, not 0:00
    under_ten = df.filter((pl.col("period") == 1) & pl.col("clock").str.starts_with("09:"))
    assert under_ten.height > 0
    assert under_ten["game_seconds"].is_between(600, 660).all()


def test_the_overtime_rows_are_in_the_third_period() -> None:
    ot = _parse("1343453").filter(pl.col("period") == 3)
    assert ot["game_seconds"].is_between(2400, 2700).all()
    assert ot["shot_value"].filter(ot["event_result"] == "made").sum() == (71 - 66) + (75 - 66)


def test_an_assist_goes_to_its_own_teams_basket() -> None:
    # the page lists a substitution of the other team between the basket and its assist
    assert ("05:18", "VMI", "KEITH.GABRIEL", "Three Point Jumper") in _assisted(_parse("1120072"), "ADAM.LONON")
    faithful = _assisted(_parse("1120072", fix_assists=False), "ADAM.LONON")
    assert ("05:18", "UNC Asheville", "CHRIS.STEPHENSON", "Leaves Game") in faithful


def test_an_assist_without_a_basket_stays_with_its_team() -> None:
    # the page has no Asheville basket near Sean Smith's assist at 8:41, only VMI's tip-in
    fixed, faithful = _parse("1120072"), _parse("1120072", fix_assists=False)
    assert ("08:41", "VMI", "JOE.CARR", "Tip In") in _assisted(faithful, "SEAN.SMITH")
    assert {team for _, team, *_ in _assisted(fixed, "SEAN.SMITH")} == {"UNC Asheville"}
    assert len(_assisted(fixed, "SEAN.SMITH")) == len(_assisted(faithful, "SEAN.SMITH"))


#: 1120072's official minutes (``individual_stats`` page of the same capture, ncaa-mbb-hoops-raw mbb/raw/2010).
_MINUTES_1120072 = {
    "DJ.CUNNIGHAM": 23,
    "AUSTIN.ALECXIH": 5,
    "CHRIS.STEPHENSON": 27,
    "JARON.LANE": 24,
    "JOHN.WILLIAMS": 34,
    "JP.PRIMM": 31,
    "MATT.DICKEY": 23,
    "SEAN.SMITH": 33,
    "ADAM.LONON": 22,
    "HUNTER.HOUSTON": 8,
    "CARL.JOSEY": 18,
    "AUSTIN.KENON": 18,
    "JOE.CARR": 13,
    "KEITH.GABRIEL": 27,
    "MICHAEL.SPARKS": 33,
    "NICK.GORE": 12,
    "STAN.OKOYE": 11,
    "RON.BURKS": 33,
    "STEPHEN.SARGENT": 5,
}


def test_a_nameless_team_rebound_is_not_a_player_on_the_floor() -> None:
    # " Deadball Rebound" names nobody and reads as "."; it used to hold a spot on both teams all game
    df = _parse("1120072")
    assert df.filter(pl.col("player_1") == ".").height > 0
    slots = [f"{side}_{i}" for side in ("home", "away") for i in range(1, 6)]
    on_floor = pl.concat([df.select(pl.col(s).alias("player"), "event_length") for s in slots]).drop_nulls("player")
    minutes = dict(on_floor.group_by("player").agg(pl.col("event_length").sum() / 60).iter_rows())
    assert set(minutes) == set(_MINUTES_1120072)
    off = [abs(minutes[p] - m) for p, m in _MINUTES_1120072.items()]
    assert sum(off) / len(off) < 2  # observed: 1.64 (2.96 with "." on the floor)


def test_a_nameless_team_rebound_is_not_a_player_box_row() -> None:
    box = ncaa_mbb_player_stats(_parse("1120072"))
    assert set(box["player"]) == set(_MINUTES_1120072)
