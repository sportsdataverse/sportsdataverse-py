"""Free-throw trips and own goals in ``parse_ncaa_bb_game_pbp``, on a real page.

Colgate at Washington, contest 6640714 (``tests/fixtures/ncaa/order_repairs/README.md``): final 90-76.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp

PAGE = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa" / "order_repairs" / "pbp_6640714.html"


def _parse(**kw: Any) -> pl.DataFrame:
    return parse_ncaa_bb_game_pbp(PAGE.read_text(encoding="utf-8"), "6640714", order_repairs=True, mens=True, **kw)


@pytest.fixture(scope="module")
def fixed() -> pl.DataFrame:
    return _parse()


def _possessions(df: pl.DataFrame, period: int, clocks: tuple[str, ...]) -> set[tuple[int, str]]:
    rows = df.filter((pl.col("period") == period) & pl.col("clock").is_in(clocks))
    assert rows.height > 0
    return set(rows.select("poss_num", "poss_team").rows())


def test_an_own_goal_after_a_turnover_scores_for_the_other_team(fixed: pl.DataFrame) -> None:
    own = fixed.filter(pl.col("event_description").str.contains("wrongbasket"))
    assert own.select("event_team", "event_type").rows() == [("Washington", "Wrong Basket (2pt Opp. Team)")]
    assert (fixed["home_score_rebuilt"][-1], fixed["away_score_rebuilt"][-1]) == (90, 76)
    assert fixed["score_source"].unique().to_list() == ["rebuilt"]


def test_bigballr_reads_that_own_goal_as_a_turnover() -> None:
    faithful = _parse(fix_own_goals=False)
    own = faithful.filter(pl.col("event_description").str.contains("wrongbasket"))
    assert own["event_type"].to_list() == ["Turnover"]
    assert (faithful["home_score_rebuilt"][-1], faithful["away_score_rebuilt"][-1]) == (90, 74)


@pytest.mark.parametrize(
    ("period", "clocks", "team", "faithful_count"),
    [
        # six substitutions between the made first throw and the missed second, then Colgate's rebound
        (1, ("06:05", "06:04"), "Colgate", 3),
        # four substitutions, and the second throw a second later
        (2, ("08:16", "08:15"), "Washington", 2),
        # both throws made, a second apart
        (2, ("16:34", "16:33"), "Washington", 2),
    ],
)
def test_a_trip_stays_in_one_possession(
    fixed: pl.DataFrame, period: int, clocks: tuple[str, ...], team: str, faithful_count: int
) -> None:
    assert {t for _, t in _possessions(fixed, period, clocks)} == {team}
    assert len(_possessions(fixed, period, clocks)) == 1
    assert len(_possessions(_parse(fix_ft_trips=False), period, clocks)) == faithful_count


def test_a_page_listing_the_second_throw_first_ends_the_trip_on_the_second(fixed: pl.DataFrame) -> None:
    # "2of2 missed" is listed before "1of2 made": Colgate's rebound two seconds later ends Washington's possession
    trip = fixed.filter((pl.col("period") == 2) & (pl.col("clock") == "04:05") & (pl.col("event_type") == "Free Throw"))
    assert trip["event_description"].str.extract(r"(\dof\d)").to_list() == ["2of2", "1of2"]
    rebound = fixed.filter((pl.col("period") == 2) & (pl.col("clock") == "04:03"))
    assert rebound["event_type"].to_list() == ["Defensive Rebound"]
    assert rebound["poss_num"][0] == trip["poss_num"][0]
    after = fixed.filter((pl.col("period") == 2) & (pl.col("clock") == "03:41"))
    assert set(after["poss_team"]) == {"Colgate"}
    assert set(after["poss_num"]) == {trip["poss_num"][0] + 1}


def test_a_made_last_throw_still_ends_the_possession(fixed: pl.DataFrame) -> None:
    last_made = fixed.filter((pl.col("period") == 2) & (pl.col("clock") == "16:33"))
    assert last_made["event_result"].to_list() == ["made"]
    after = fixed.filter((pl.col("period") == 2) & (pl.col("clock") == "16:22"))
    assert set(after["poss_num"]) == {last_made["poss_num"][0] + 1}


def test_the_options_change_nothing_else(fixed: pl.DataFrame) -> None:
    faithful = _parse(fix_ft_trips=False)
    for col in ("clock", "event_team", "event_type", "player_1", "home_score_rebuilt", "away_score_rebuilt"):
        assert fixed[col].equals(faithful[col], null_equal=True), col
