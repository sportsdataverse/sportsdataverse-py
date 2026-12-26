"""``fix_score_order``: a page's Score cell belongs to the right teams whichever order it is written in (NM-0861)."""

from __future__ import annotations

import gzip
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_pbp_order import _orient_scores

FX = Path(__file__).parents[1] / "fixtures" / "ncaa"

# contest -> (page, men's, final (home, away), the maxima bigballR's reading gives, its rows whose score drops)
PAGES = {
    "1613299": ("bigballr/html/pbp_1613299.html", True, (67, 78), (78, 67), 0),  # home-first on every row
    "1717225": ("score_order/pbp_1717225.html.gz", False, (66, 55), (66, 66), 88),  # home-first on the made shots
    "859305": ("score_order/pbp_859305.html.gz", True, (49, 55), (55, 55), 55),  # home-first on the other rows
}
# an away-first page, which the fix must leave alone
AWAY_FIRST = ("order_repairs/pbp_3953854.html", True)


def _parse(page: str, contest: str, mens: bool, **kw: bool) -> pl.DataFrame:
    raw = (FX / page).read_bytes()
    html = (gzip.decompress(raw) if page.endswith(".gz") else raw).decode("utf-8", errors="replace")
    return parse_ncaa_bb_game_pbp(html, contest, mens=mens, order_repairs=True, **kw)


def _maxima(df: pl.DataFrame) -> tuple[int, int]:
    return df["home_score"].max(), df["away_score"].max()


def _dips(df: pl.DataFrame) -> int:
    """Rows where either posted score is lower than on the row before."""
    return df.select(((pl.col("home_score").diff() < 0) | (pl.col("away_score").diff() < 0)).sum()).item()


def _share_on_the_rebuilt_score(df: pl.DataFrame) -> float:
    same = (df["home_score"] == df["home_score_rebuilt"]) & (df["away_score"] == df["away_score_rebuilt"])
    return same.mean()


@pytest.mark.parametrize("contest", list(PAGES))
def test_the_posted_score_reaches_the_final_on_its_own_teams(contest: str) -> None:
    page, mens, final, as_read, dips = PAGES[contest]
    fixed = _parse(page, contest, mens)
    assert _maxima(fixed) == final
    assert fixed.select("home_running_score", "away_running_score").row(-1) == final
    # observed: 0.997 (1613299), 0.986 (1717225), 0.994 (859305)
    assert _share_on_the_rebuilt_score(fixed) > 0.98

    faithful = _parse(page, contest, mens, fix_score_order=False)
    assert _maxima(faithful) == as_read
    # a posted score that falls back is the sign of the mixed order
    assert (_dips(fixed), _dips(faithful)) == (0, dips)
    assert fixed.height == faithful.height


@pytest.mark.parametrize(
    ("contest", "basket"),
    [
        ("1717225", "POWELL,KATIE made Layup - WHEATLEY,NIKKI Assist"),
        ("859305", "SABIA,MORGAN made Three Point Jumper - BURTON,MILTON Assist"),
    ],
)
def test_a_mixed_page_keeps_the_assist_its_order_lost(contest: str, basket: str) -> None:
    # rows of one second sort on the posted pair, so a mixed page put an assist away from its basket and lost it
    page, mens, *_ = PAGES[contest]
    fixed, faithful = _parse(page, contest, mens), _parse(page, contest, mens, fix_score_order=False)
    assert basket in fixed["event_description"].to_list()
    assert basket not in faithful["event_description"].to_list()
    assert fixed["is_assisted"].sum() == faithful["is_assisted"].sum() + 1


def test_rows_of_a_second_with_a_basket_have_no_vote() -> None:
    # after a 2-0 lead the page lists one second backwards: layup (4-3), foul (2-3), three (2-3)
    def row(second: int, event: str, team: str, home: int, away: int) -> dict[str, object]:
        result = None if event == "Commits Foul" else "made"
        return {"period": 1, "game_seconds": second, "event_type": event, "event_result": result,
                "event_team": team, "home_score": home, "away_score": away}  # fmt: skip

    rows = [
        row(10, "Layup", "Home", 2, 0),
        row(20, "Layup", "Home", 4, 3),
        row(20, "Commits Foul", "Away", 2, 3),
        row(20, "Three Point Jumper", "Away", 2, 3),
    ]
    _orient_scores(rows, "Home", "Away", {"Layup": 2, "Three Point Jumper": 3})
    assert [(r["home_score"], r["away_score"]) for r in rows] == [(2, 0), (4, 3), (2, 3), (2, 3)]


def test_an_away_first_page_is_unchanged() -> None:
    page, mens = AWAY_FIRST
    assert _parse(page, "3953854", mens).equals(_parse(page, "3953854", mens, fix_score_order=False))
