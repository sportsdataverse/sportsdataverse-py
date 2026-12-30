"""WTA Grand Slam outcomes and reusable page boundaries, from recorded responses."""

import json
from pathlib import Path

from sportsdataverse.tennis import wta_parsers, wta_runtime

FIXTURES = Path(__file__).parent / "fixtures"


def test_australian_open_interruptions_match_player_histories():
    capture = json.loads((FIXTURES / "wta_interrupted.json").read_text(encoding="utf-8"))
    rows = wta_parsers.parse_wta_tournament_matches(capture)
    assert rows.height == 2
    for row, source, history in zip(rows.iter_rows(named=True), capture["matches"], capture["histories"], strict=True):
        assert (source["PlayerIDA"], source["PlayerIDB"]) == (history["player_1"], history["player_2"])
        assert (source["EventID"], str(source["EventYear"])) == (history["tourn_nbr"].strip(), history["tourn_year"])
        assert row["match_id"] == source["MatchID"]
        assert row["outcome"] == {"R": "retired", "D": "walkover"}[history["reason_code"]]
        assert row["winner"] == {"2": "a", "3": "b"}[source["Winner"]]
        assert row["sets_played"] == len(history["scores"].split())
        assert (row["set1_a"], row["set1_b"]) == ((5, 0) if history["scores"] == "5-0" else (None, None))
        assert row["set2_a"] is row["set2_b"] is None


def test_wta_reused_ranking_response_keeps_its_original_page(monkeypatch):
    raw = json.loads((FIXTURES / "wta/rankings.json").read_text(encoding="utf-8"))
    pages = [{**raw, "items": raw["items"][:4]}, {**raw, "items": raw["items"][4:]}]
    assert 4 < len(raw["items"]) < 8
    monkeypatch.setattr(wta_runtime, "PAGE_SIZE", 4)
    monkeypatch.setattr(wta_runtime.FEED, "get", lambda url, query: pages[query.get("page", 0)])
    url = wta_runtime.HOST + "/players/ranked"
    for _ in range(2):
        assert wta_runtime._get(url)["items"] == raw["items"]
    assert wta_runtime._get(url, {"page": 0})["items"] == raw["items"][:4]
