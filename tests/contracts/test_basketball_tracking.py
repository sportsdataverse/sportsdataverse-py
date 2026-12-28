"""WNBA 2026 source slices from wehoop-wnba-stats-raw, wnba_stats/json.

The fixture retains the source schedule flags and, for each endpoint, the
team identifiers and first player's time or first matchup's time. Game
1022600241 has real null teams and zero-ID empty lists under true flags.
"""

import csv
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.basketball_tracking import ENDPOINTS, classify, main


@pytest.fixture
def captures():
    return json.loads((Path(__file__).parent / "fixtures/bball_box_parity/wnba_tracking.json").read_bytes())


@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_valid_partial_and_empty(captures, endpoint):
    for game, status in (("1022600001", "present"), ("1022600241", "empty")):
        header = captures[game]["schedule"]
        source = captures[game][endpoint]
        team_ids = header["home_team_id"], header["away_team_id"]
        raw = json.dumps(source).encode()
        assert classify(raw, endpoint, game, *team_ids) == status
        assert classify(raw, endpoint, game, *reversed(team_ids)) == "schedule_conflict"
        assert classify(raw[:-5], endpoint, game, *team_ids) == "malformed"
        if status == "present":
            source[ENDPOINTS[endpoint]]["awayTeam"] = None
            assert classify(json.dumps(source).encode(), endpoint, game, *team_ids) == "partial"


def test_invalid_stats_and_duplicate(captures):
    game = "1022600001"
    endpoint = "boxscoreplayertrackv3"
    src = captures[game][endpoint]
    box = src[ENDPOINTS[endpoint]]
    players = box["homeTeam"]["players"]
    args = (endpoint, game, box["homeTeamId"], box["awayTeamId"])
    players.append(players[0])
    assert classify(json.dumps(src).encode(), *args) == "invalid_player"
    players.pop()
    players[0]["statistics"].clear()
    assert classify(json.dumps(src).encode(), *args) == "partial"


def test_report_preserves_good_endpoints(tmp_path, captures):
    captures.pop("clock_capture")
    schedule = tmp_path / "wnba_stats_schedule_master.parquet"
    rows = [v["schedule"] for v in captures.values()]
    pl.DataFrame(rows).write_parquet(schedule)
    for game, entry in captures.items():
        for endpoint in ENDPOINTS:
            folder = tmp_path / "json" / endpoint / "2026"
            folder.mkdir(exist_ok=True, parents=True)
            (folder / f"{game}.json").write_text(json.dumps(entry[endpoint]))
    out = tmp_path / "audit.csv"
    argv = ["--season", "2026", "--league", "wnba", "--root", str(tmp_path), "--out", str(out)]
    assert main(argv) == 1
    with out.open() as src:
        result = list(csv.DictReader(src))
    assert len(result) == 6
    assert all(v["listed"] == "True" for v in result)
    assert [v["status"] for v in result] == ["present"] * 3 + ["empty"] * 3
    assert main(argv) == 2
    pl.DataFrame(rows[:1]).write_parquet(schedule)
    assert main([*argv[:-1], str(tmp_path / "clean.csv")]) == 0
    (tmp_path / "json/boxscoreplayertrackv3/2026/1022600001.json").unlink()
    assert main([*argv[:-1], str(tmp_path / "missing.csv")]) == 1
    pl.DataFrame([rows[0], rows[0]]).write_parquet(schedule)
    assert main([*argv[:-1], str(tmp_path / "ambiguous.csv")]) == 2


def test_noncanonical_minutes_are_distinct_from_missing(captures):
    # 5:60 is the observed value for player 1641656 in WNBA game 1022600003.
    endpoint = "boxscoredefensivev2"
    doc = captures["clock_capture"]
    box = doc[ENDPOINTS[endpoint]]
    assert (
        classify(json.dumps(doc).encode(), endpoint, box["gameId"], box["homeTeamId"], box["awayTeamId"])
        == "noncanonical_clock"
    )


def test_conflicting_empty_team_cannot_enter_recovery_queue(captures):
    game = "1022600241"
    for name, key in ENDPOINTS.items():
        raw = captures[game][name]
        box = raw[key]
        if isinstance(box["homeTeam"], dict):
            box["homeTeam"]["teamId"] = box["awayTeamId"]
            assert classify(json.dumps(raw).encode(), name, game, None, None) == "wrong_team"
            return
    pytest.fail("expected a captured empty team")
