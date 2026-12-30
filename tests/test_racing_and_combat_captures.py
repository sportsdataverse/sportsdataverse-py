"""Check racing and combat feeds against recorded source identities and outcomes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from sportsdataverse import _codegen_runtime
from sportsdataverse.boxing import boxerbook, open_boxing
from sportsdataverse.boxing.boxerbook_parsers import parse_boxerbook_results
from sportsdataverse.boxing.open_boxing_parsers import parse_open_boxing_bouts
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.mma import ufc
from sportsdataverse.mma.mma_espn_parsers import parse_mma_bouts
from sportsdataverse.mma.ufc_parsers import parse_ufc_scorecards
from sportsdataverse.racing.racing_espn_parsers import parse_racing_results, parse_racing_standings
from sportsdataverse.sumo import sumo_runtime
from sportsdataverse.sumo.sumo_parsers import parse_sumo_shikonas


def _load(name: str) -> dict:
    return json.loads((Path(__file__).parent / "fixtures" / f"{name}.json").read_bytes())


@pytest.mark.parametrize("series", ["f1", "irl", "nascar-premier"])
def test_race_positions_and_season_ranks_follow_their_own_driver_ids(series):
    race = _load(f"espn/racing/{series}/core-v2/event")
    assert parse_racing_results(race).select("session_id", "athlete_id", "position").rows() == [
        (int(session["id"]), int(driver["id"]), driver["order"])
        for session in race["competitions"]
        for driver in session["competitors"]
    ]
    season = _load(f"espn/racing/{series}/site-v2/standings")
    drivers = parse_racing_standings(season).drop_nulls("athlete_id")
    assert drivers.select("athlete_id", "rank").rows() == [
        (int(entry["athlete"]["id"]), next(s["value"] for s in entry["stats"] if s.get("name") == "rank"))
        for group in season["children"]
        for entry in group["standings"]["entries"]
        if "athlete" in entry
    ]


@pytest.mark.parametrize("league", ["ufc", "pfl"])
def test_espn_fighter_sides_use_explicit_order_even_when_the_winner_is_listed_second(league):
    raw = _load(f"espn/mma/{league}/core-v2/event_competitions")
    rows = parse_mma_bouts(raw).rows(named=True)
    assert len(rows) == len(raw["items"])
    for row, bout in zip(rows, raw["items"]):
        assert row["bout_id"] == int(bout["id"])
        assert row["scheduled_rounds"] == bout["format"]["regulation"]["periods"]
        for fighter in bout["competitors"]:
            assert row[f"fighter_{fighter['order']}_id"] == int(fighter["id"])
            assert (row["winner"] == fighter["order"]) == fighter["winner"]


def test_ufc_scorecards_preserve_each_judges_totals_by_fighter():
    raw = _load("ufc/scorecards")
    scores = parse_ufc_scorecards(raw)
    assert scores.select("fight_id", "judge_id", "fighter_id", "score").rows() == [
        (bout["FightId"], judge["JudgeId"], fighter["FighterId"], fighter["Score"])
        for bout in raw["LiveEventDetail"]["FightCard"]
        for judge in bout["Result"].get("FightScores") or []
        for fighter in judge["Fighters"]
    ]


def test_boxerbook_draws_and_stoppages_keep_their_result_and_participants():
    raw = _load("boxerbook/results")
    bouts = parse_boxerbook_results(raw)
    assert bouts.select("bout_id", "a_name", "b_name", "winner", "method", "round").rows() == [
        (b["id"], b["a"]["name"], b["b"]["name"], b["winner"], b["method"], b["round"]) for b in raw["bouts"]
    ]


@pytest.mark.parametrize("name", ["bouts", "scheduled_bouts"])
def test_open_boxing_distinguishes_scheduled_and_completed_rounds(name):
    raw = _load(f"open_boxing/{name}")
    bouts = parse_open_boxing_bouts(raw)
    assert bouts.select("bout_id", "winner", "total_rounds", "scheduled_rounds").rows() == [
        (b["boutId"], b["result"]["winner"], b["result"]["totalRounds"], b["scheduledRounds"]) for b in raw["items"]
    ]


@pytest.mark.parametrize(
    ("name", "wrapper", "path"),
    [
        ("ufc/event", ufc.ufc_event, "/api/v3/event/live/1300.json"),
        ("ufc/fight_stats", ufc.ufc_fight_stats, "/api/v3/fight/live/12617.json"),
        ("boxerbook/rankings", boxerbook.boxerbook_rankings, "/v1/rankings/hea"),
        ("open_boxing/bouts", open_boxing.open_boxing_bouts, "/api/bouts/all/index.json"),
        ("open_boxing/scheduled_bouts", open_boxing.open_boxing_scheduled_bouts, "/api/bouts/scheduled/index.json"),
        ("open_boxing/reigns", open_boxing.open_boxing_reigns, "/api/reigns/all/index.json"),
        ("open_boxing/champions", open_boxing.open_boxing_champions, "/api/champions/all/index.json"),
    ],
)
def test_combat_getters_rebuild_the_recorded_route_and_request_stamp(monkeypatch, name, wrapper, path):
    capture = _load(name)
    body = {k: v for k, v in capture.items() if k != "_request"}

    def replay(url, params, **kwargs):
        assert url.endswith(path)
        assert params == ({"publisher": "boxerbook"} if name == "boxerbook/rankings" else {})
        return body["items"] if name.startswith("open_boxing/") else body

    monkeypatch.setattr(_codegen_runtime, "_get", replay)
    assert wrapper(**capture["_request"], return_parsed=False) == capture


def test_sumo_name_changes_keep_the_wrestler_and_tournament():
    raw = _load("sumo/shikonas")
    wrestler = _load("sumo/rikishi")
    assert parse_sumo_shikonas(raw).select("rikishi_id", "basho_id", "shikona", "shikona_jp").rows() == [
        (wrestler["id"], int(change["bashoId"]), change["shikonaEn"], change["shikonaJp"] or None)
        for change in raw["items"]
    ]


@pytest.mark.parametrize("explicit", [{"limit": 4}, {"skip": 0}, {}])
def test_sumo_does_not_mutate_the_first_page_or_follow_explicit_offsets(monkeypatch, explicit):
    raw = _load("sumo/ranks")
    size = 4
    first = raw["items"][:size]
    offsets = []

    def replay(url, params=None):
        offset = params.get("skip", 0)
        offsets.append(offset)
        return {"items": raw["items"][offset : offset + size] if offset else first}

    monkeypatch.setitem(sumo_runtime.PAGE_ROWS, "ranks", size)
    monkeypatch.setattr(sumo_runtime.FEED, "get", replay)
    answer = sumo_runtime._get(f"{sumo_runtime.HOST}/ranks", {**raw["_request"], **explicit})
    assert offsets == ([0] if explicit else [0, 4, 8])
    assert first == raw["items"][:size]
    assert answer["items"] == (first if explicit else raw["items"])


@pytest.mark.parametrize("fault", ["repeated", "malformed", "over_budget"])
def test_sumo_rejects_a_broken_page_instead_of_returning_partial_or_duplicate_results(monkeypatch, fault):
    raw = _load("sumo/rikishis")
    first = raw["records"][:2]
    later = {"repeated": first, "malformed": None, "over_budget": raw["records"][2:4]}[fault]
    pages = iter([{**raw, "records": first}, {**raw, "records": later}])
    monkeypatch.setitem(sumo_runtime.PAGE_ROWS, "rikishis", len(first))
    monkeypatch.setattr(sumo_runtime, "MAX_PAGES", 2)
    monkeypatch.setattr(sumo_runtime.FEED, "get", lambda *a, **kw: next(pages))
    reason = {"repeated": "repeated", "malformed": "without a records list", "over_budget": "did not end"}
    with pytest.raises(AssetFetchError, match=reason[fault]):
        sumo_runtime._get(f"{sumo_runtime.HOST}/rikishis", raw["_request"])
