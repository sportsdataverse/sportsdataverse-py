"""Real market fields from cfbfastR-cfb-raw/cfb/betting/json/<game>.json odds_full.items."""

import json
from pathlib import Path

from sportsdataverse.cfb.cfb_pbp import _pregame_line

BOOKS = json.loads(Path(__file__).with_name("core_pregame_lines.json").read_text())


def test_closing_handicap_is_not_current_or_open():
    books = BOOKS["401520361"]
    assert _pregame_line(books) == _pregame_line(books[::-1]) == (-18.5, 32.5, True, "close", "ESPN BET")
    assert _pregame_line(BOOKS["401752665"]) == (13.5, 46.5, False, "close", "ESPN BET")


def test_only_pregame_books_can_supply_the_fallback():
    assert _pregame_line(BOOKS["401628351"]) is None
    assert _pregame_line(BOOKS["401856634"]) == (-28.5, 52.5, True, "close", "DraftKings")
