"""Offline identity and source-boundary checks on recorded league responses."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse import _codegen_runtime as rt
from sportsdataverse.australian_football import afl_parsers, afl_runtime, squiggle_parsers, squiggle_runtime
from sportsdataverse.errors import NoDataError
from sportsdataverse.lacrosse import nll_parsers, nll_runtime, pll_parsers, pll_runtime
from sportsdataverse.ultimate import ufa_parsers, ufa_runtime

FIXTURES = Path(__file__).parent / "fixtures"


def _read(path):
    return json.loads((FIXTURES / f"{path}.json").read_text(encoding="utf8"))


def _replay(monkeypatch, *responses):
    calls = []
    answers = iter(responses)

    def read(url, params=None, **kwargs):
        calls.append((url, params))
        return next(answers)

    monkeypatch.setattr(rt, "_get", read)
    return calls


def test_ufa_goal_sequences_are_local_to_each_recording_team():
    raw = _read("ufa/game_events")
    events = ufa_parsers.parse_ufa_game_events(raw)
    assert events["game_id"].unique().to_list() == [raw["_request"]["gameID"]]
    for side in ("home", "away"):
        observed = events.filter(recorded_by=side)
        original = raw["data"][f"{side}Events"]
        assert observed.select("sequence", "event_type_id").rows() == [
            (i, e["type"]) for i, e in enumerate(original, 1)
        ]
        goals = observed.filter(pl.col("event_type_id").is_in([15, 19]))
        assert goals["event_type"].to_list() == [
            "Goal" if e["type"] == 19 else "Score by the opponent" for e in original if e["type"] in (15, 19)
        ]


def test_ufa_game_and_season_queries_stay_separate(monkeypatch):
    stats, roster = _read("ufa/player_game_stats"), _read("ufa/players")
    game, season = stats.pop("_request"), roster.pop("_request")
    calls = _replay(monkeypatch, stats, roster)
    body = ufa_runtime._get(f"{ufa_runtime.HOST}/playerGameStats", game)
    players = ufa_runtime._get(f"{ufa_runtime.HOST}/players", season)
    assert calls[0][1] == body["_request"] == game
    assert calls[1][1] == players["_request"] == season
    rows = ufa_parsers.parse_ufa_player_game_stats(body)
    assert rows.select("game_id", "team_id", "player_id").rows() == [
        (game["gameID"], p["teamID"], p["player"]["playerID"]) for p in stats["data"]
    ]


def test_nll_penalties_at_one_clock_keep_repeated_players_and_both_teams():
    raw = _read("nll/match_penalties")
    penalties = nll_parsers.parse_nll_match_penalties(raw)
    assert penalties.select("match_id", "period", "time_remaining", "team_id", "player_id").rows() == [
        (raw["details"]["id"], int(period), p["remainingTime"], p["squad"]["id"], p["player"]["id"])
        for period, group in raw["penalties"].items()
        for p in group
    ]
    simultaneous = penalties.filter(period=4, time_remaining="00:01")
    assert simultaneous.height == 5 and simultaneous["team_id"].n_unique() == 2


def test_nll_week_requires_at_least_one_match(monkeypatch):
    week = _read("nll/schedule")["items"][0]
    url = "https://nllstatsapp.aordev.com/"
    query = {"data_type": "schedule", "phase": "PO", "season": 2026, "week": week["number"]}
    _replay(monkeypatch, [week])
    result = nll_parsers.parse_nll_schedule(nll_runtime._get(url, query))
    assert result["match_id"].to_list() == [m["id"] for m in week["matches"]]
    for invalid in ([], None, week["name"], [None], [{}]):
        _replay(monkeypatch, [{**week, "matches": invalid}])
        with pytest.raises(NoDataError, match="no schedule"):
            nll_runtime._get(url, query)


def test_pll_two_point_goals_reconcile_both_sides():
    game = pll_parsers.parse_pll_game(_read("pll/game_2026-ev-4")).row(0, named=True)
    box = pll_parsers.parse_pll_team_box(_read("pll/team_box_2026-ev-4"))
    for side in ("home", "away"):
        team = box.filter(team_id=game[f"{side}_team_id"]).row(0, named=True)
        assert team["goals"] == 13
        assert team["goals"] + team["two_point_goals"] == game[f"{side}_score"]


def test_pll_game_and_international_schedule_paths_determine_the_stamp(monkeypatch):
    game = _read("pll/game_2026-ev-4")
    schedule = _read("pll/glg_schedule_intlm_2026")
    _replay(monkeypatch, {"data": game}, {"data": schedule})
    event = pll_runtime._get(f"{pll_runtime.HOST}/api/v4/events/2026-ev-4")
    games = pll_runtime._get(f"{pll_runtime.HOST}/api/glg/intlm/games", {"year": 2026})
    assert event["_request"] == game["_request"]
    assert games["_request"] == schedule["_request"]


def test_afl_matches_reference_the_competition_season_and_its_round():
    rounds = afl_parsers.parse_afl_rounds(_read("afl/rounds"))
    matches = afl_parsers.parse_afl_matches(_read("afl/matches"))
    ladder = afl_parsers.parse_afl_ladder(_read("afl/ladder"))
    season = int(_read("afl/rounds")["_request"]["comp_season_id"])
    assert season in afl_parsers.parse_afl_seasons(_read("afl/seasons"))["season_id"]
    assert ladder["season_id"].unique().to_list() == matches["season_id"].unique().to_list() == [season]
    assert ladder["round"].unique().to_list() == [24]
    assert matches["round"].unique().to_list() == [1]
    assert {m["round"]["id"] for m in _read("afl/matches")["matches"]} == set(rounds.filter(round=1)["round_id"])


def test_afl_page_replay_does_not_extend_the_original_season_list(monkeypatch):
    raw = _read("afl/seasons")
    seasons = raw["compSeasons"]
    meta = {**raw["meta"], "pagination": {**raw["meta"]["pagination"], "numPages": 2}}
    first, second = ({"meta": meta, "compSeasons": rows} for rows in (seasons[:6], seasons[6:]))
    calls = _replay(monkeypatch, first, second, first, second, first)
    url = f"{afl_runtime.HOST}/competitions/1/compseasons"
    for _ in range(2):
        body = afl_runtime._get(url, {"pageSize": 6})
        assert body["compSeasons"] == seasons
        assert body["_request"]["competition_id"] == raw["_request"]["competition_id"]
    page = afl_runtime._get(url, {"pageSize": 6, "page": 0})
    assert page["compSeasons"] == first["compSeasons"] == seasons[:6]
    assert [p.get("page") for _, p in calls] == [None, "1", None, "1", "0"]


def test_squiggle_team_can_have_multiple_projections_per_round():
    raw = _read("squiggle/projected_ladder")
    table = squiggle_parsers.parse_squiggle_projected_ladder(raw)
    assert table.select("season", "round", "team_id", "source_id").rows() == [
        (r["year"], r["round"], r["teamid"], r["sourceid"]) for r in raw["ladder"]
    ]
    assert table.filter(team_id=1)["source_id"].to_list() == [1, 36]
    sources = squiggle_parsers.parse_squiggle_sources(_read("squiggle/sources"))
    assert table.filter(source_id=1)["source"].unique().item() == sources.filter(source_id=1)["source"].item()


def test_squiggle_keeps_zero_rounds_and_quotes_separators(monkeypatch):
    raw = _read("squiggle/projected_ladder")
    calls = _replay(monkeypatch, raw)
    names = ";".join(dict.fromkeys(row["source"] for row in raw["ladder"]))
    params = {"q": "ladder", "year": 2026, "round": 0, "source": names, "team": None}
    body = squiggle_runtime._get(squiggle_runtime.HOST, params)
    assert calls[0][0].endswith("?q=ladder;year=2026;round=0;source=Spline%3BWhat%20Snoo%20Thinks")
    assert body["_request"] == {"q": "ladder", "year": "2026", "round": "0", "source": names}
