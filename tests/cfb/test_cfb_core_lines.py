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


def test_processor_exposes_the_quote_that_was_selected(monkeypatch):
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    proc = CFBPlayProcess(gameId=401520361, join_participants=False)
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp._download_json", lambda *_: {"items": BOOKS["401520361"]})
    assert proc.__helper__espn_cfb_odds_information__() == (-18.5, 32.5, True, True, True)
    assert (proc.odds_provider, proc.odds_line_type) == ("ESPN BET", "close")


def test_forecasts_do_not_supplant_books_or_fill_a_missing_market():
    line = _pregame_line(BOOKS["401013445"])
    assert line is not None and line[-1] == "Westgate"
    assert _pregame_line(BOOKS["400869211"]) is None


def test_core_close_contains_prices_instead_of_points():
    # The close fields contain -110 and -120 in 401520145. The current period
    # contains the actual home handicap and game total.
    assert _pregame_line(BOOKS["401520145"]) == (-0.5, 54.5, True, "current", "ESPN BET")
    assert _pregame_line(BOOKS["401117496"]) == (-14, None, True, "current", "DraftKings")
    assert _pregame_line(BOOKS["401112073"]) == (-43, None, True, "current", "DraftKings")


def test_quote_comparison_reports_unplayed_postponement(tmp_path):
    """Projected from cfb/betting/json and cfb/json/raw for the postponed Miami game."""
    from tools.compare_cfb_lines import compare

    sample = json.loads(Path(__file__).with_name("core_postponed_400937492.json").read_text())
    (tmp_path / "summary_400937492.json").write_text(json.dumps(sample["summary"]))
    row = compare(sample["capture"], tmp_path)
    assert row is not None and row["status"] == "changed"
    assert row["replay_skipped"] == "STATUS_POSTPONED"
    assert "plays" not in row
