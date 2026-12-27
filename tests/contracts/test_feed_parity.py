"""Check the WPBL and MLS joins directly against captured feed order and values."""

import json
from pathlib import Path

import pandas as pd
import polars as pl
from polars.testing import assert_frame_equal

from sportsdataverse.baseball.wpbl.wpbl_parsers import parse_wpbl_batting
from sportsdataverse.soccer.mls.mls_api_parsers import parse_mls_match_events

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def test_batting_player_keys_match_the_original_team_and_game():
    raw = json.loads((FIXTURES / "wpbl/batting.json").read_bytes())
    box = raw["boxscore"]
    expected = [
        (box["game_id"], team["id"], person["id"], person["name"])
        for team in box["teams"]
        for person in team["players"]
        if "hitting" in person and str(person.get("spot")) in set("123456789")
    ]
    assert len(expected) >= 18
    frame = parse_wpbl_batting(raw)
    assert frame.select("game_id", "team_id", "player_id", "player").rows() == expected
    pd.testing.assert_frame_equal(parse_wpbl_batting(raw, return_as_pandas=True), frame.to_pandas())


def _number(value):
    return float(value) if value is not None else None


def test_match_event_coordinates_and_penalties_follow_event_time():
    raw = json.loads((FIXTURES / "mls_api/match_events.json").read_bytes())
    expected = []

    # The feed is newest first. Both tables promise chronological order.
    def event_time(record):
        event = record["event"]
        return (event.get("shot_at_goal") or event).get("event_time", event["event_time"])

    for record in sorted(raw["events"], key=event_time):
        if record["type"] not in ("shot_at_goals", "penalties"):
            continue
        event = record["event"]
        # A nested penalty shot supplies the result but inherits its location.
        shot = event.get("shot_at_goal") or {}
        target = tuple(_number(shot.get(key, event.get(key))) for key in ("target_position_y", "target_position_z"))
        expected.append(
            (
                str(shot.get("event_id", event["event_id"])),
                _number(shot.get("position_x", event.get("position_x"))),
                _number(shot.get("position_y", event.get("position_y"))),
                *((None, None) if target == (0.0, 0.0) else target),
            )
        )
    frames = parse_mls_match_events(raw)
    pandas_frames = parse_mls_match_events(raw, return_as_pandas=True)
    assert len(expected) == 29 and any(row[-2:] == (None, None) for row in expected)
    assert (
        frames["shots"].select("event_id", "position_x", "position_y", "goal_mouth_y", "goal_mouth_z").rows()
        == expected
    )
    assert frames.keys() == pandas_frames.keys()
    for key, frame in frames.items():
        # Conversion via pandas' native nullable integers preserves identifiers
        # and stoppage minutes that a float round trip would lose.
        assert_frame_equal(pl.from_pandas(pandas_frames[key]), frame, check_exact=True)


def test_generated_examples_use_the_discoverable_capture_schemas(monkeypatch):
    import importlib
    import yaml
    from sportsdataverse.discover import list_functions

    schemas = FIXTURES.parents[1] / "tools/codegen/schemas/native"
    kinds = {"character": pl.String, "integer": pl.Int64, "logical": pl.Boolean, "numeric": pl.Float64}

    def check(frame, columns):
        assert list(frame.schema.items()) == [(col["name"], kinds[col["type"]]) for col in columns]

    wpbl = importlib.import_module("sportsdataverse.baseball.wpbl.wpbl")
    mls = importlib.import_module("sportsdataverse.soccer.mls.mls_api")
    batting = json.loads((FIXTURES / "wpbl/batting.json").read_bytes())
    events = json.loads((FIXTURES / "mls_api/match_events.json").read_bytes())
    monkeypatch.setattr(wpbl, "_get", lambda *a, **kw: batting)
    monkeypatch.setattr(mls, "_get", lambda *a, **kw: events)
    assert "wpbl_batting" in list_functions("wpbl")
    assert "mls_match_events" in list_functions("mls")
    game = batting["boxscore"]["game_id"]
    assert game in wpbl.wpbl_batting.__doc__
    check(wpbl.wpbl_batting(game), yaml.safe_load((schemas / "wpbl/batting.yaml").read_bytes())["columns"])
    match = events["match_info"]["match_id"]
    assert match in mls.mls_match_events.__doc__
    frames = mls.mls_match_events(match)
    specs = yaml.safe_load((schemas / "mls_api/match_events.yaml").read_bytes())["frames"]
    assert list(frames) == [s["section"] for s in specs]
    for spec in specs:
        check(frames[spec["section"]], spec["columns"])
