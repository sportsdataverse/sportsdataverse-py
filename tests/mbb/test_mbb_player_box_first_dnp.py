"""A game is kept when the first player ESPN lists didn't play (real 2023-24 and 2024-25 men's games).

Fixture provenance: ``tests/fixtures/mbb_player_box_first_dnp/README.md``.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_player_box import helper_mbb_player_box

FIX = Path(__file__).parents[1] / "fixtures" / "mbb_player_box_first_dnp"


def _final(game_id: str) -> dict:
    return json.loads((FIX / f"{game_id}.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(("game_id", "played", "listed"), [("401598912", 24, 67), ("401721722", 18, 42)])
def test_a_game_that_lists_a_player_who_sat_out_first_is_kept(game_id: str, played: int, listed: int) -> None:
    final = _final(game_id)
    first = final["boxscore"]["players"][0]["statistics"][0]["athletes"][0]
    assert first["didNotPlay"] is True and not first["stats"]  # the case the parser used to drop

    box = helper_mbb_player_box(final)

    assert box.height == listed
    on_floor = box.filter(pl.col("did_not_play") == False)
    assert on_floor.height == played and on_floor["minutes"].null_count() == 0
    points = on_floor.group_by("team_id").agg(pl.col("points").sum(), pl.col("team_score").first())
    assert points.height == 2 and points["points"].to_list() == points["team_score"].to_list()


def test_a_game_with_no_stats_for_the_first_team_is_still_skipped() -> None:
    assert helper_mbb_player_box(_final("401724704")).height == 0
