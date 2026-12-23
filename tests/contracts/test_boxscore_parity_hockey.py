"""NHL.com's plays rebuild ESPN's skater box on two real games: 2010-11, and 2023-24 with teammate blocks."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from tools.validation.checks.boxscore_parity_hockey import (
    KEY,
    STATS,
    espn_skater_box,
    goalie_assists,
    nhl_plays_box,
)
from tools.validation.checks.boxscore_parity_sources import compare

FIXTURES = Path(__file__).parent.parent / "fixtures" / "nhl_box_agreement"


def _game(game_id: int) -> dict[str, Any]:
    return json.loads(gzip.decompress((FIXTURES / f"plays_and_espn_box_{game_id}.json.gz").read_bytes()))


@pytest.mark.parametrize("game_id", [2010020334, 2023020325])
def test_the_plays_rebuild_espns_box(game_id: int) -> None:
    game = _game(game_id)
    box = espn_skater_box(game["espn_summary"])
    out = compare(nhl_plays_box(game["nhl_plays"]), box, KEY, STATS)
    assert box.height >= 35 and box[STATS].null_count().sum_horizontal().item() == 0
    assert out["stat"].to_list() == STATS
    assert set(out["exact_pct"]) == {100.0} and set(out["joined_pct"]) == {100.0}
    assert (out["nonzero_n"] > 0).all()  # every stat happened, so none passes on zeros alone
    assert set(out["ours_only"]) == {0}
    skaters = [p for p in game["nhl_plays"]["rosterSpots"] if p["positionCode"] != "G"]
    assert nhl_plays_box(game["nhl_plays"]).height == len(skaters)
    assert box.unique(KEY).height == box.height


def _goal(payload: dict[str, Any]) -> dict[str, Any]:
    return next(p["details"] for p in payload["plays"] if p["typeDescKey"] == "goal")


@pytest.mark.parametrize("game_id", [2010020334, 2023020325])
@pytest.mark.parametrize("assist", ["assist1PlayerId", "assist2PlayerId"])
def test_an_assist_for_the_beaten_goalie_is_refused(game_id: int, assist: str) -> None:
    payload = _game(game_id)["nhl_plays"]
    goalie = next(p["playerId"] for p in payload["rosterSpots"] if p["positionCode"] == "G")
    _goal(payload).update({"goalieInNetId": goalie, assist: goalie})
    with pytest.raises(ValueError, match="beaten goalie"):
        nhl_plays_box(payload)


def test_a_player_who_did_not_dress_is_refused() -> None:
    payload = _game(2023020325)["nhl_plays"]
    _goal(payload)["scoringPlayerId"] = 999
    with pytest.raises(ValueError, match="999"):
        nhl_plays_box(payload)


def test_an_espn_skater_without_a_jersey_is_refused() -> None:
    summary = _game(2023020325)["espn_summary"]
    groups = summary["boxscore"]["players"][0]["statistics"]
    skater = next(a for g in groups if g["name"] == "forwards" for a in g["athletes"] if a["stats"])
    del skater["athlete"]["jersey"]
    with pytest.raises(KeyError, match="jersey"):
        espn_skater_box(summary)


def test_a_teammate_block_is_nobodys_block() -> None:
    game = _game(2023020325)
    plays = game["nhl_plays"]["plays"]
    by_teammate = [p for p in plays if p["details"].get("reason") == "teammate-blocked"]
    assert by_teammate
    want = espn_skater_box(game["espn_summary"])["blocked_shots"].sum()
    assert nhl_plays_box(game["nhl_plays"])["blocked_shots"].sum() == want
    for play in by_teammate:
        play["details"]["reason"] = "blocked"
    assert nhl_plays_box(game["nhl_plays"])["blocked_shots"].sum() > want


def test_a_goalie_credited_with_an_assist_is_reported() -> None:
    goals = pl.DataFrame(
        {
            # the fault, a skater's assist, no assist, then two rows that each miss one condition of the fault
            "event_type": ["GOAL", "GOAL", "GOAL", "SHOT", "GOAL"],
            "event_player_2_id": [8475883, 8478402, None, 8475883, 8475883],
            "event_player_2_type": ["Assist", "Assist", None, "Assist", "Goalie"],
            "event_goalie_id": [8475883, 8475883, 8475883, 8475883, 8475883],
        }
    )
    assert goalie_assists(goals).height == 1


def test_a_match_penalty_is_fifteen_minutes() -> None:
    payload = _game(2023020325)["nhl_plays"]
    before = nhl_plays_box(payload)["pim"].sum()
    play = next(p for p in payload["plays"] if p["details"].get("committedByPlayerId"))
    was = play["details"]["duration"]
    play["details"].update(typeCode="MAT", duration=5)
    assert nhl_plays_box(payload)["pim"].sum() == before - was + 15


@pytest.mark.parametrize("plays", ["none", "no reason"])
def test_a_payload_with_missing_fields_still_gives_a_box(plays: str) -> None:
    payload = _game(2023020325)["nhl_plays"]
    want = nhl_plays_box(payload)["goals"].sum()
    if plays == "none":
        payload["plays"], want = [], 0
    for play in payload["plays"]:
        play["details"].pop("reason", None)
    box = nhl_plays_box(payload)
    assert box.height >= 35 and box["goals"].sum() == want
