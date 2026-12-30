"""Recorded timing keys and request provenance across motorsport feeds."""

import importlib

import pytest

from tests.test_league_feeds import _DOCS, _answer, _frame, _load, _runtime


@pytest.mark.parametrize(
    "stem,short",
    [
        ("indycar", "session_results"),
        ("motogp", "grid"),
        ("motogp", "session_results"),
        ("openf1", "car_data"),
        ("nascar", "pit_stops"),
        ("nascar", "driver_points"),
        ("nascar", "loop_stats"),
        ("nascar", "lap_times"),
        ("nascar", "schedule"),
    ],
)
def test_wrapper_reconstructs_capture_request(monkeypatch, stem, short):
    doc = _DOCS[stem]
    ep = next(e for e in doc["endpoints"] if e["short"] == short)
    module = importlib.import_module(f"sportsdataverse.{doc['getter_module'].split('.')[1]}.{stem}")
    body = _load(stem, short)
    stamp = body.pop("_request")
    wire = body["items"] if set(body) == {"items"} else body
    request = _answer(monkeypatch, wire)
    wrapper = getattr(module, f"{stem}_{short}")
    actual = wrapper(**ep["example_args"])
    assert actual.equals(_frame(stem, short))
    [(url, params, _)] = request.calls
    assert {**_runtime(stem).FEED.path_args(url), **(params or {})} == stamp


@pytest.mark.parametrize("short,key", [("pit_stops", "lap_number"), ("laps", "lap_number"), ("stints", "stint_number")])
def test_openf1_timing_keys(short, key):
    cols = ["session_key", "meeting_key", "driver_number", key]
    assert _frame("openf1", short).select(cols).rows() == [
        tuple(item[c] for c in cols) for item in _load("openf1", short)["items"]
    ]


def test_indycar_finish_order_and_laps():
    records = _load("indycar", "session_results")["records"]
    assert _frame("indycar", "session_results").select("driver_id", "position", "laps_completed").rows() == [
        (int(r["DriversID"]), int(r["PositionFinish"]), int(r["LapsComplete"])) for r in records
    ]


def test_motogp_grid_and_results_follow_distinct_sources():
    grid = _load("motogp", "grid")["items"]
    results = _load("motogp", "session_results")["classification"]
    assert _frame("motogp", "grid").select("rider_id", "position", "team_name").rows() == [
        (r["rider"]["riders_id"], r["qualifying_position"], r["team_name"]) for r in grid
    ]
    assert _frame("motogp", "session_results").select("rider_id", "position", "team_id").rows() == [
        (r["rider"]["riders_id"], r["position"], r["team"]["id"]) for r in results
    ]


def test_nascar_pits_and_lap_clocks_retain_car_and_race():
    pits = _load("nascar", "pit_stops")
    laps = _load("nascar", "lap_times")
    race = int(laps["_request"]["race_id"])
    assert _frame("nascar", "pit_stops").select("race_id", "car_number", "lap", "driver_name").rows() == [
        (race, p["vehicle_number"], p["lap_count"], p["driver_name"]) for p in pits["items"]
    ]
    assert _frame("nascar", "lap_times").select("race_id", "car_number", "lap", "driver_id").rows() == [
        (race, d["Number"], lap["Lap"], d["NASCARDriverID"]) for d in laps["laps"] for lap in d["Laps"]
    ]
