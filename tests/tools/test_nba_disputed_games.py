import json
from pathlib import Path

import pytest

from tools.nba_disputed_games import GAMES, disputed, inspect_game

CAPTURE = Path(__file__).parents[1] / "fixtures" / "nba_disputes"
LEDGER = json.loads((CAPTURE / "producer_ledger.json").read_bytes())


@pytest.mark.parametrize(("year", "expected"), [(1997, [40, 0, 4]), (2004, [0])])
def test_new_captures_still_reproduce_the_producer_hold(year, expected):
    games = [inspect_game(CAPTURE, year, gid) for gid in GAMES[year]]
    assert all(disputed(game) for game in games)
    assert [len(game.pop("review_order_indices")) for game in games] == expected
    assert games == LEDGER[str(year)]


def test_missing_game_cannot_clear_a_hold():
    with pytest.raises(ValueError, match="game sources"):
        inspect_game(CAPTURE, 2004, GAMES[1997][0])
