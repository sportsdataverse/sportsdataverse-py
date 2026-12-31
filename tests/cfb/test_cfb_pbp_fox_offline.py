"""Offline tests for the FoxSports-sourced CFB play processor backup.

Runs a captured Fox ``cfb/event/{id}/data`` payload (Kent State @ Florida State,
2025-09-20, FSU 66-10) through the adapter + the unmodified ``CFBPlayProcess``,
asserting the full EPA/WPA/box pipeline completes and the output is
game-consistent. No network: the Fox fetch is monkeypatched with the fixture.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import _team_timeout_windows
from sportsdataverse.cfb.cfb_pbp_fox import fox_cfb_play_process, fox_to_espn_summary

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures"


def _load_fox(name="fox_cfb_event_41616_data.json"):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def test_adapter_produces_espn_summary_shape():
    summary = fox_to_espn_summary(_load_fox())
    assert set(summary).issuperset({"header", "drives"})
    comp = summary["header"]["competitions"][0]
    assert comp["playByPlaySource"] == "full"
    sides = {c["homeAway"] for c in comp["competitors"]}
    assert sides == {"home", "away"}
    drives = summary["drives"]["previous"]
    assert len(drives) > 10
    nplays = sum(len(d["plays"]) for d in drives)
    assert nplays > 150
    # a real play carries the load-bearing structured fields
    p = drives[0]["plays"][1]
    assert p["start"]["yardsToEndzone"] is not None
    assert p["type"]["text"] in {"Rush", "Pass Reception", "Kickoff"}
    assert ":" in p["clock"]["displayValue"]  # MM:SS


def test_fox_event_tags_take_precedence_over_pass_and_penalty_text():
    summary = fox_to_espn_summary(_load_fox("fox/fox_cfb_401856679.json"))
    by_id = {str(p["id"]): p for d in summary["drives"]["previous"] for p in d["plays"]}
    sack = by_id["43065126"]
    assert "pass" in sack["text"] and "PENALTY" in sack["text"]
    assert sack["type"]["text"] == "Sack"
    interception = by_id["43065138"]
    assert "pass INTERCEPTED" in interception["text"]
    assert interception["type"]["text"] == "Pass Interception Return"


def test_archive_format_raises():
    fox = _load_fox()
    # strip modalPlay from every play -> looks like an archive-format game
    for s in fox["pbp"]["sections"]:
        for g in s["groups"]:
            for play in g["plays"]:
                play.pop("modalPlay", None)
    with pytest.raises(ValueError, match="archive-format"):
        fox_to_espn_summary(fox)


def _patch_fetch(monkeypatch, fox):
    # _fox_get returns the parsed JSON dict directly (no Response wrapper).
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp_fox._fox_get", lambda *a, **k: fox)


def test_fox_without_odds_has_no_market_total(monkeypatch):
    """R895-6: with no odds the Fox path runs on the neutral pick'em line, whose 55.5 total is the
    default: ``overUnderAvailable`` False in the payload and on every play, not null (unknown)."""
    _patch_fetch(monkeypatch, _load_fox())
    out = fox_cfb_play_process(41616)
    assert out["gameSpreadAvailable"] is False
    assert out["overUnderAvailable"] is False
    flags = pl.DataFrame(out["plays"], infer_schema_length=None)["overUnderAvailable"]
    assert flags.unique().to_list() == [False]


def test_fox_cfb_pbp_full_pipeline(monkeypatch):
    _patch_fetch(monkeypatch, _load_fox())
    out = fox_cfb_play_process(41616)
    assert out["source"] == "fox"
    plays = out["plays"]
    assert len(plays) > 150
    df = pl.DataFrame(plays, infer_schema_length=None)
    # EPA + WPA computed for every play; box score built
    assert "EPA" in df.columns and df["EPA"].is_not_null().all()
    assert "wpa" in df.columns and df["wpa"].is_not_null().all()
    assert "advBoxScore" in out
    # down/distance/possession populated
    assert df["down"].drop_nulls().is_in([1, 2, 3, 4]).all()
    # game-consistent: the home blowout winner (FSU, id 3) has higher EPA/play
    epa = df.filter(pl.col("scrimmage_play")).group_by("pos_team").agg(pl.col("EPA").mean().alias("epa"))
    by = dict(zip(epa["pos_team"].to_list(), epa["epa"].to_list()))
    assert len(by) == 2  # both teams have possessions
    assert by[3] > by[67]  # FSU (winner) out-EPAs Kent State


@pytest.mark.parametrize(
    ("capture", "charged"),
    [
        ("fox_cfb_event_41616_data.json", [(2, 2, 3), (2, 1, 3), (3, 3, 2)]),
        (
            "fox/fox_cfb_401856679.json",
            [(2, 3, 2), (2, 2, 2), (3, 2, 3), (4, 2, 2), (4, 2, 1), (4, 2, 0), (4, 1, 0)],
        ),
    ],
)
def test_every_fox_timeout_is_charged(monkeypatch, capture, charged):
    """(period, home left, visitors left) after each "Timeout #<n> by <team>" row, as Fox numbers them.

    Fox leaves the period off these rows, and it never logs a television break as a timeout (ESPN does from 2023 on).
    """
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp_fox._fox_get", lambda path, **kw: _load_fox(capture))
    feeds = []

    def counted(*args, espn_feed=True):
        feeds.append(espn_feed)
        return _team_timeout_windows(*args, espn_feed=espn_feed)

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp._team_timeout_windows", counted)
    plays = pl.DataFrame(fox_cfb_play_process(41616)["plays"], infer_schema_length=None)
    assert feeds == [False]
    rows = plays.filter(pl.col("text").str.starts_with("Timeout #"))
    assert rows.select("period.number", "end.homeTeamTimeouts", "end.awayTeamTimeouts").rows() == charged


@pytest.mark.parametrize("break_first", [True, False])
def test_a_fox_timeout_at_the_two_minute_break_is_charged(monkeypatch, break_first):
    """The 2025 capture with its first Florida State timeout moved from 1:26 to the break's clock, on either side of it."""
    capture = _load_fox()
    for plays in (g["plays"] for s in capture["pbp"]["sections"] for g in s["groups"]):
        called = next((p for p in plays if p.get("playDescription") == "Timeout #1 by FSU."), None)
        if called:
            plays.remove(called)
            stop = next(i for i, p in enumerate(plays) if p["title"] == "Two Minute Warning")
            assert plays[stop]["timeOfPlay"] == "2:00"
            plays.insert(stop + break_first, called | {"timeOfPlay": "2:00"})
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp_fox._fox_get", lambda path, **kw: capture)
    plays = pl.DataFrame(fox_cfb_play_process(41616)["plays"], infer_schema_length=None)
    rows = plays.filter(pl.col("text").str.starts_with("Timeout #"))
    assert rows.select("clock.displayValue", "end.homeTeamTimeouts").rows() == [("2:00", 2), ("0:18", 1), ("5:41", 3)]


def test_int_play_dtypes_types_float_columns_back_to_int():
    """pandas hands back a documented-integer column as float64 when any play leaves it empty; the
    boundary types it back, so polars 2.0's ``is_in([2, 3])`` (which raises on Float64) works."""
    from sportsdataverse.cfb.cfb_pbp import _int_play_dtypes

    plays = pl.DataFrame(
        {
            "period.number": [1.0, None, 2.0],
            "start.yardLine": [25.0, None, 97.0],
            "start.yardsToEndzone": [75.0, None, 3.0],
            "start.down": pl.Series([1, 2, None], dtype=pl.Int64),
            "start.team.id": ["3", "67", None],  # a string id is not this function's to retype
            # a fraction would be truncated without an error: the column is left as it is
            "end.yardsToEndzone": [10.0, 12.5, None],
            "text": ["a", "b", "c"],
        }
    )
    out = plays.with_columns(_int_play_dtypes(plays))
    for c in ("period.number", "start.yardLine", "start.yardsToEndzone", "start.down"):
        assert out.schema[c] == pl.Int64, c
    assert out.schema["start.team.id"] == pl.String
    assert out["end.yardsToEndzone"].to_list() == [10.0, 12.5, None]
    assert out["start.yardsToEndzone"].to_list() == [75, None, 3]
    assert out["start.yardsToEndzone"].is_in([2, 3]).to_list() == [False, None, True]


def test_fox_play_with_no_spot_processes(monkeypatch):
    """A Fox play with no spot makes ``start.yardsToEndzone`` and ``start.yardLine`` Float64 after
    ``json_normalize``; the WP derivation's ``start.yardsToEndzone.is_in([2, 3])`` raised
    ``InvalidOperationError`` on it under polars 2.0 (main run 49512262515). The play is nulled here so
    the case holds whatever the fixture carries; the guard is the published Int64 dtype."""
    import sportsdataverse.cfb.cfb_pbp_fox as fox_mod

    to_summary = fox_mod.fox_to_espn_summary

    def _no_spot(fox_data):
        summary = to_summary(fox_data)
        play = summary["drives"]["previous"][0]["plays"][1]
        play["start"]["yardsToEndzone"] = None
        play["start"]["yardLine"] = None
        return summary

    monkeypatch.setattr(fox_mod, "fox_to_espn_summary", _no_spot)
    _patch_fetch(monkeypatch, _load_fox())
    out = fox_cfb_play_process(41616)
    df = pl.DataFrame(out["plays"], infer_schema_length=None)
    assert df["wpa"].is_not_null().all()
    # published as integers, not 75.0
    assert df.schema["start.yardsToEndzone"] == pl.Int64


def test_fox_cfb_pbp_raw_returns_summary(monkeypatch):
    _patch_fetch(monkeypatch, _load_fox())
    summary = fox_cfb_play_process(41616, raw=True)
    assert summary["source"] == "fox"
    assert "drives" in summary and "header" in summary
    assert "plays" not in summary  # not processed


def test_fox_cfb_pbp_cleaning_pipeline(monkeypatch):
    _patch_fetch(monkeypatch, _load_fox())
    out = fox_cfb_play_process(41616, process=False)
    assert out["source"] == "fox"
    assert len(out["plays"]) > 150
    # cleaning path stops before EPA
    df = pl.DataFrame(out["plays"], infer_schema_length=None)
    assert "EPA" not in df.columns


# --------------------------------------------------------------------------------------
# Field position against Fox's own geometry (B-M37). ``yardStart`` is an ABSOLUTE 0-100 spot
# measured from the AWAY goal line (football/fox_common.py, the Game on Paper path), so the
# yards to the end zone are ``spot`` when the home team has the ball and ``100 - spot`` when
# the away team does. Possession is the drive group's team (``entityLink``), never the play.
# --------------------------------------------------------------------------------------

_SPECIAL = ("Kickoff", "Punt", "Field Goal", "Extra Point", "Two-Point", "Timeout", "End ", "Penalty")


# The two committed real captures: KENT @ FSU (full) and OKLA @ MICH (trimmed: the drive groups
# carry only ``entityLink.contentUri`` and the plays no team logo, so the side must come from it).
_CAPTURES = ("fox_cfb_event_41616_data.json", "fox/fox_cfb_401856679.json")


def _fox_team_id(entity):
    import re

    uri = entity.get("uri") or entity.get("contentUri") or (entity.get("entityLink") or {}).get("contentUri") or ""
    m = re.search(r"/teams/(\d+)", uri)
    return m.group(1) if m else None


def _snaps_by_side(name):
    from sportsdataverse.football.fox_common import _pos

    fox = _load_fox(name)
    head = fox["header"]
    sides = {_fox_team_id(head["leftTeam"]): "away", _fox_team_id(head["rightTeam"]): "home"}  # Fox: left = away
    emitted = [p for d in fox_to_espn_summary(fox)["drives"]["previous"] for p in d["plays"]]
    raw = []
    for section in fox["pbp"]["sections"]:
        for group in section.get("groups") or []:
            side = sides.get(_fox_team_id(group.get("entityLink") or {}))
            raw.extend((side, play) for play in group.get("plays") or [])
    assert len(raw) == len(emitted)  # the adapter emits one play per Fox play, in order
    out = {"home": [], "away": []}
    for (side, play), espn in zip(raw, emitted):
        events = ((play.get("modalPlay") or {}).get("play") or {}).get("events") or []
        spot = _pos(events[0].get("yardStart")) if events else None
        if side is None or spot is None or any(s in espn["type"]["text"] for s in _SPECIAL):
            continue
        want = spot if side == "home" else 100 - spot
        out[side].append((espn["text"], espn["start"]["yardsToEndzone"], want))
    return out


@pytest.mark.parametrize("name", _CAPTURES)
def test_home_snap_field_position_matches_fox_geometry(name):
    home = _snaps_by_side(name)["home"]
    assert len(home) > 40
    wrong = [(text, got, want) for text, got, want in home if got != want]
    assert not wrong, f"{len(wrong)} of {len(home)} home snaps mirrored, e.g. {wrong[:2]}"


@pytest.mark.parametrize("name", _CAPTURES)
def test_away_snap_field_position_matches_fox_geometry(name):
    away = _snaps_by_side(name)["away"]
    assert len(away) > 40
    wrong = [(text, got, want) for text, got, want in away if got != want]
    assert not wrong, f"{len(wrong)} of {len(away)} away snaps mirrored, e.g. {wrong[:2]}"


def test_no_coverage_final_header_is_not_a_completed_game(monkeypatch):
    """Fox answers an uncovered game with a FINAL header and ``pbp.sections == []`` (B-M6).

    The fetch succeeded and the answer is "nothing here", so the backup raises ``NoDataError``
    (never a completed 0-play game); the adapter alone warns and does not report it final.
    """
    from sportsdataverse.errors import NoDataError

    fox = _load_fox("fox/fox_cfb_no_coverage.json")
    assert fox["header"]["eventStatus"] == 3 and fox["pbp"]["sections"] == []  # the real shape
    _patch_fetch(monkeypatch, fox)
    with pytest.raises(NoDataError, match="no play-by-play"):
        fox_cfb_play_process(int(fox["header"]["id"]))
    with pytest.warns(UserWarning, match="no play-by-play"):
        summary = fox_to_espn_summary(fox)
    assert summary["drives"]["previous"] == []
    assert summary["header"]["competitions"][0]["status"]["type"]["completed"] is False


def test_backup_makes_no_espn_request(monkeypatch):
    """The ESPN-outage backup never reaches ESPN: no participants, roster or odds fetch (B-M28)."""
    import requests

    calls = []

    def _record(self, method, url, *a, **k):
        calls.append(url)
        raise requests.exceptions.ConnectionError("network blocked in this test")

    monkeypatch.setattr(requests.Session, "request", _record)
    # download() backs off between retries; skip the waits so a regression fails fast
    monkeypatch.setattr("sportsdataverse.dl_utils._retry_delay", lambda *a, **k: 0)
    _patch_fetch(monkeypatch, _load_fox())
    out = fox_cfb_play_process(41616)
    assert len(out["plays"]) > 150
    assert calls == []


@pytest.mark.parametrize("file", ["fox_cfb_event_41616_data.json", "fox/fox_cfb_401856679.json"])
def test_drive_scores_resolve_by_team_and_preserve_previous_score(file):
    raw = _load_fox(file)
    groups = [g for s in raw["pbp"]["sections"] for g in s["groups"]]

    def timeline():
        drives = fox_to_espn_summary(raw)["drives"]["previous"]
        return [(p["homeScore"], p["awayScore"]) for d in drives for p in d["plays"]]

    expected = timeline()
    assert expected[-1] == (raw["header"]["rightTeam"]["score"], raw["header"]["leftTeam"]["score"])
    for g in groups:
        for sc in g["scores"]:
            team = next(t for t in (raw["header"]["leftTeam"], raw["header"]["rightTeam"]) if sc["title"] == t["name"])
            sc.update(uri=team["uri"], title="same label")
        g["scores"].reverse()
    assert timeline() == expected
    scoring = next(g for g in groups if any(sc["changed"] for sc in g["scores"]))
    changed = next(sc for sc in scoring["scores"] if sc["changed"])
    scoring["scores"].append({**changed, "score": "100"})
    conflict = timeline()
    assert conflict != expected and conflict[-1] == expected[-1]
    assert all(100 not in pair for pair in conflict)
    scoring["scores"].remove(changed)
    scoring["scores"].pop()
    assert timeline() == conflict
