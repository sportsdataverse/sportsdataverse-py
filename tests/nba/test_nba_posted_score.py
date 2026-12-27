"""Possession points and margins come from the plays, not from the score the feed posts beside them (NM-0925).

Every test runs on real rows (``tests/fixtures/pro_posted_score/README.md``) or, for the G League, on a committed
capture with one posted score replaced. The finals below are the box scores', never read from the play-by-play.
"""

from __future__ import annotations

import json
import pathlib

import polars as pl
import pytest

from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_play_context import _margin_by_order_index
from sportsdataverse.nba.nba_possession_flags import (
    _running_score,
    _with_running_score,
    add_two_for_one_flags,
)
from sportsdataverse.nba.nba_possessions import build_possessions

FIX = pathlib.Path(__file__).resolve().parents[1] / "fixtures"
#: game -> {team id: box score points}
FINALS = {
    "1021800021": {1611661320: 80, 1611661317: 72},
    "1021900079": {1611661319: 70, 1611661322: 99},
    "1022100182": {1611661323: 98, 1611661313: 69},
    "1041800403": {1611661322: 82, 1611661328: 98},
    "0020900216": {1610612759: 118, 1610612744: 104},
}
LONG = ["1021800021", "1021900079", "1022100182"]


def _pbp(game_id: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / "pro_posted_score" / "pbp.parquet").filter(pl.col("game_id") == game_id)


def _counted() -> pl.Expr:
    return 2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")


@pytest.mark.parametrize("game_id", list(FINALS))
def test_each_teams_possession_points_are_its_final_score(game_id: str) -> None:
    poss = build_possessions(_pbp(game_id))
    assert dict(poss.group_by("offense_team_id").agg(pl.col("points").sum()).iter_rows()) == FINALS[game_id]


@pytest.mark.parametrize(("game_id", "rows", "worst"), [(LONG[0], 151, 64), (LONG[1], 150, 32), (LONG[2], 172, 54)])
def test_no_possession_takes_the_jump_in_the_posted_score(game_id: str, rows: int, worst: int) -> None:
    pbp = _pbp(game_id)
    # the trap is in the source: without what each shot was worth, the posted score decides
    by_posted = build_possessions(pbp.drop("shot_value"))
    assert by_posted["points"].max() == worst
    poss = build_possessions(pbp)
    assert poss.height == by_posted.height == rows
    assert poss["points"].max() == 3
    assert (poss["points"] == poss.select(_counted()).to_series()).all()


def test_margin_at_change_follows_the_plays() -> None:
    pbp = _pbp("1021800021")
    poss = add_two_for_one_flags(build_possessions(pbp), pbp)
    # Pondexter's layup (order 72) answers the three posted 78-72: Los Angeles trails 16-18, then it is 18-18
    layup = poss.filter(pl.col("start_order_index") == 72).row(0, named=True)
    after = poss.filter(pl.col("possession_number") == layup["possession_number"] + 1).row(0, named=True)
    assert (layup["points"], layup["margin_at_change"], after["margin_at_change"]) == (2, -2, 0)
    margin = _margin_by_order_index(pbp)
    assert (margin[71], margin[72]) == (2, 0)


def test_a_half_that_ends_on_a_technical_foul_gains_no_possession() -> None:
    # Thibault's technical and the end of the half are the only rows after the last rebound; the free throw it gave
    # was shot when the 3rd quarter opened. The posted score made those two rows a one-point possession.
    poss = build_possessions(_pbp("1041800403"))
    assert poss.filter(pl.col("period") == 2)["end_order_index"].max() == 179
    opener = poss.filter(pl.col("period") == 3).row(0, named=True)
    assert (opener["start_order_index"], opener["points"], opener["ftm"]) == (182, 1, 1)


def test_plays_that_miss_the_final_keep_the_posted_score() -> None:
    # Mason Jr.'s made free throw is an untyped row: the plays add up to 117 and the Spurs scored 118
    out = _with_running_score(_pbp("0020900216").sort("order_index"))
    posted = out.select(_running_score("score_home").alias("h"), _running_score("score_away").alias("a"))
    assert out["_home"].equals(posted["h"], check_names=False) and out["_away"].equals(posted["a"], check_names=False)
    assert out.select("_home", "_away").row(-1) == (118, 104)


def test_a_frame_without_the_play_columns_keeps_the_posted_score() -> None:
    pbp = _pbp("1021800021").sort("order_index")
    out = _with_running_score(pbp.drop("shot_value"))
    assert out["_home"].equals(pbp.select(_running_score("score_home")).to_series(), check_names=False)


def test_g_league_single_free_throw_counts_its_points() -> None:
    payload = json.loads((FIX / "nbagl_engine" / "2022400003" / "playbyplayv3.json").read_text())
    pbp = enhanced_pbp_from_payload(payload, league_id="20").sort("order_index")
    right = build_possessions(pbp)
    assert (right["points"] != right.select(_counted()).to_series()).any()  # "Free Throw 2PT" is one make, two points
    # post the final early, as the WNBA feed did: on the first made shot of the game
    final = pbp.select(_running_score("score_home").max().alias("h"), _running_score("score_away").max().alias("a"))
    first = pbp.filter(pl.col("event_type") == "made_shot")["order_index"][0]
    wrong = pbp.with_columns(
        pl.when(pl.col("order_index") == first).then(pl.lit(str(v))).otherwise(pl.col(c)).alias(c)
        for c, v in (("score_home", final["h"][0]), ("score_away", final["a"][0]))
    )
    assert build_possessions(wrong).equals(right)


def test_thin_frames_still_build() -> None:
    pbp = _pbp("1021800021")
    assert build_possessions(pbp.drop("score_home", "score_away"))["points"].sum() == 0
    untyped = pbp.with_columns(sub_type=pl.lit(None))
    assert build_possessions(untyped)["points"].sum() == 152
    # one game's margins need no game_id
    assert _margin_by_order_index(pbp.drop("game_id")) == _margin_by_order_index(pbp)
