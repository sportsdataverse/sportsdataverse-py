"""Replay notebook cells against the vendor example and the December 25 event-only projection."""

import ast
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.odds.the_odds_api_parsers import parse_toa_event_markets, parse_toa_event_odds

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / "examples/notebooks/12_odds_intro.ipynb"
EXAMPLE = ROOT / "tests/fixtures/the_odds_api/event_odds_alternate_spreads_spec_example.json"


@pytest.mark.parametrize("scope", ["priced", "event", "empty"])
def test_price_cells_preserve_event_visibility(scope, capsys):
    event = json.loads(EXAMPLE.read_bytes())
    # The incident returned exactly the six event fields. Project the same fields from
    # the public example, without fabricating a fixture or altering any price.
    payload = event if scope == "priced" else {k: v for k, v in event.items() if k != "bookmakers"}
    if scope == "empty":
        payload = {}
    frame = parse_toa_event_odds(payload)
    menu = parse_toa_event_markets(payload)
    odds = SimpleNamespace(
        toa_sports_odds=lambda **kw: frame, toa_event_odds=lambda **kw: frame, toa_event_markets=lambda **kw: menu
    )
    ns = dict(
        pl=pl,
        odds=odds,
        SPORT=event["sport_key"],
        games={"id": [event["id"]]},
        datetime=datetime,
        timedelta=timedelta,
        timezone=timezone,
    )
    cells = json.loads(NOTEBOOK.read_bytes())["cells"]
    for cell in cells[8:23:2]:
        code = ast.parse("".join(cell["source"]))
        exec(compile(code, str(NOTEBOOK), "exec"), ns)
    for board in (ns["board"], ns["one_book"]):
        assert board.height == frame.height
        if frame.width:
            assert_frame_equal(board.select(frame.columns), frame)
    assert ("No prices posted" in capsys.readouterr().out) == (scope != "priced")
    if scope == "priced":
        assert frame.height == 6
        assert_frame_equal(ns["board"], frame)
    else:
        assert ns["moneylines"].is_empty()
        assert ns["opinions"].is_empty()


def test_a_book_that_prices_one_side_of_a_game_gets_no_fair_chance():
    # Detroit at Buffalo as The Odds API listed it on December 28, 2026 (rows of the rendered tutorial page).
    quotes = pl.DataFrame(
        {
            "event_id": ["game"] * 4,
            "bookmaker_key": ["draftkings", "draftkings", "fanatics", "fanatics"],
            "outcome_name": ["Buffalo Sabres", "Detroit Red Wings"] * 2,
            "outcome_price": [-125, 105, -125, 105],
        }
    )
    cells = ["".join(c["source"]) for c in json.loads(NOTEBOOK.read_bytes())["cells"]]
    code = next(c for c in cells if "opinions = " in c)

    def opinions(moneylines):
        ns = {"pl": pl, "moneylines": moneylines}
        exec(compile(code, str(NOTEBOOK), "exec"), ns)
        return ns["opinions"]

    assert_frame_equal(opinions(quotes).select(quotes.columns), quotes)
    one_side_gone = opinions(quotes.head(3))
    assert set(one_side_gone["bookmaker_key"]) == {"draftkings"}
    assert one_side_gone["fair"].sum() == pytest.approx(1)
    assert one_side_gone["hold"].min() > 0
