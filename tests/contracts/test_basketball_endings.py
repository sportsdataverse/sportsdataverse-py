"""Projected ESPN summary captures, December 27 2026. Original plays, game,
header and player boxes, including two starters without athlete IDs.
"""

import copy
import gzip
import json
from pathlib import Path

import pytest

from tools.validation.basketball_endings import review


def _game(game: int) -> dict:
    root = Path(__file__).parent / "fixtures" / "bball_box_parity"
    return json.loads(gzip.decompress((root / f"ending_{game}.json.gz").read_bytes()))


@pytest.mark.parametrize(("game", "score"), [(400833423, [90, 52]), (400916384, [85, 92]), (400926737, [80, 76])])
def test_terminal_marker_can_disagree_even_when_final_is_rebuilt(game, score):
    raw = _game(game)
    original = copy.deepcopy(raw)
    result = review(raw, game)
    assert result["raw"] != score
    assert result["parsed"] == result["player_totals"] == result["header"] == score
    assert result["corroborated_stale_marker"]
    assert result["findings"] == ([] if game == 400833423 else ["player_identity"])
    assert raw == original


def test_truncated_feed_with_complete_player_totals_stays_unresolved():
    result = review(_game(303160062), 303160062)
    assert not result["corroborated_stale_marker"]
    assert result["player_totals"] == result["header"]
    assert {"unfinished_clock", "scoring_sequence"} <= set(result["findings"])


def test_missing_box_and_false_final_do_not_pass():
    raw = _game(400833423)
    raw["boxscore"]["players"].pop()
    result = review(raw, 400833423)
    assert not result["corroborated_stale_marker"]
    assert "player_totals" in result["findings"]
    raw["header"]["competitions"][0]["status"]["type"]["completed"] = False
    with pytest.raises(ValueError, match="requested final"):
        review(raw, 400833423)


def test_wrong_game_and_duplicate_play_are_not_evidence():
    raw = _game(400833423)
    with pytest.raises(ValueError, match="requested final"):
        review(raw, 400916384)
    raw["plays"][-1]["id"] = raw["plays"][-2]["id"]
    result = review(raw, 400833423)
    assert "play_identity" in result["findings"]
    assert not result["corroborated_stale_marker"]


def test_repeated_known_player_blocks_corroboration():
    raw = _game(400833423)
    rows = raw["boxscore"]["players"][0]["statistics"][0]["athletes"]
    first, second, *_ = [r for r in rows if r["didNotPlay"] is False]
    second["athlete"]["id"] = first["athlete"]["id"]
    result = review(raw, 400833423)
    assert result["player_totals"] == result["header"]
    assert "duplicate_player" in result["findings"]
    assert not result["corroborated_stale_marker"]
