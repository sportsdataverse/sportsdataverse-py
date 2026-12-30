"""Tests for the cross-provider CFB crosswalks (``sportsdataverse.cfb.cfb_crosswalk``).

The bulk of this file is **offline**: the normalization layer and the pure
``_merge_*`` builders need no network, and the network adapters + public
functions are exercised by monkeypatching the provider wrappers with tiny
synthetic frames. A small live-gated section at the bottom (``SDV_PY_LIVE_TESTS=1``)
smoke-tests the real endpoints.
"""

from __future__ import annotations

import json
from collections import Counter
from typing import Any

import pandas as pd
import polars as pl
import pytest

import sportsdataverse.cfb.cfb_crosswalk as cw
from sportsdataverse.cfb.cfb_crosswalk import (
    _ODDS_SCHEMA,
    _ROSTER_SCHEMA,
    _SCHEDULE_SCHEMA,
    _TEAMS_SCHEMA,
    _ascii_fold,
    _iso_date,
    _matched_sources,
    _matchup_key,
    _materialize,
    _merge_odds,
    _merge_rosters,
    _merge_schedule,
    _merge_teams,
    _norm_jersey,
    _norm_person,
    _norm_team,
    _pick,
    _thread_map,
    _yahoo_date,
    cfb_odds_events_crosswalk,
    cfb_rosters_crosswalk,
    cfb_schedule_crosswalk,
    cfb_teams_crosswalk,
)
from tests.conftest import load_fixture, skip_if_no_live

# ===========================================================================
# Normalization layer
# ===========================================================================


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("Ohio State Buckeyes", "ohio state buckeyes"),
        ("OHIO STATE BUCKEYES", "ohio state buckeyes"),  # case-fold
        ("San José State Spartans", "san jose state spartans"),  # accents
        ("Texas A&M Aggies", "texas a m aggies"),  # punctuation -> space
        ("Miami (FL) Hurricanes", "miami hurricanes"),  # alias collapse
        ("Ole Miss Rebels", "mississippi rebels"),  # alias
        ("UConn Huskies", "connecticut huskies"),  # alias
        ("North Carolina State Wolfpack", "nc state wolfpack"),  # Fox vs ESPN/Yahoo
        ("Grambling State Tigers", "grambling tigers"),  # FCS alias (drops "State")
        ("Delaware Fightin' Blue Hens", "delaware blue hens"),  # FCS alias
        ("Tennessee-Martin Skyhawks", "ut martin skyhawks"),  # FCS alias
        ("  Florida   Gators  ", "florida gators"),  # whitespace collapse
        (None, ""),
        ("", ""),
    ],
)
def test_norm_team(raw: str, expected: str) -> None:
    assert _norm_team(raw) == expected


def test_norm_team_aliases_are_non_colliding() -> None:
    """Every alias value is a distinct team key (aliases only unify, never merge
    two different teams)."""
    values = list(cw._TEAM_ALIASES.values())
    # no alias maps onto another alias's *source* (would chain unexpectedly)
    assert not (set(cw._TEAM_ALIASES) & set(values)), "alias source/target overlap"


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("C.J. Stroud", "cj stroud"),  # initials collapsed
        ("Stroud, C.J.", "cj stroud"),  # inverted "Last, First" + initials collapsed
        ("CJ Stroud", "cj stroud"),  # matches the dotted form
        ("Marvin Harrison Jr.", "marvin harrison jr"),
        ("Kenneth Walker III", "kenneth walker iii"),
        (None, ""),
        ("", ""),
    ],
)
def test_norm_person(raw: str, expected: str) -> None:
    assert _norm_person(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [("07", "7"), ("#0", "0"), ("23", "23"), ("", ""), (None, ""), (12, "12"), ("00", "0")],
)
def test_norm_jersey(raw: Any, expected: str) -> None:
    assert _norm_jersey(raw) == expected


def test_matchup_key_is_order_independent() -> None:
    assert _matchup_key("ohio state buckeyes", "akron zips") == _matchup_key("akron zips", "ohio state buckeyes")
    assert _matchup_key("b team", "") == "b team"  # empty side dropped


def test_yahoo_date_parses_and_tolerates_garbage() -> None:
    assert _yahoo_date("2026-08-29T11:00:00-05:00") == "2026-08-29"
    # an evening Central kickoff is the next UTC day, as ESPN dates it
    assert _yahoo_date("2025-09-26T20:00:00-05:00") == "2025-09-27"
    assert _yahoo_date("not a date") is None
    assert _yahoo_date(None) is None


def test_iso_date_takes_prefix() -> None:
    assert _iso_date("2024-09-07T23:30Z") == "2024-09-07"
    assert _iso_date(None) is None


def test_ascii_fold_and_pick_and_matched_sources() -> None:
    assert _ascii_fold("Hawaiʻi") == "Hawaii"
    assert _pick({"a": None, "b": 2}, "a", "b") == 2
    assert _pick({"a": None}, "a", "missing") is None
    assert _matched_sources([("espn", True), ("fox", False), ("yahoo", True)]) == "espn+yahoo"


def test_thread_map_empty_and_single_take_serial_path() -> None:
    # 0/1 items skip the pool entirely (the <= 1 short-circuit) but must still
    # return a list with fn applied — same contract as the concurrent path.
    assert _thread_map(lambda x: x * 2, []) == []
    assert _thread_map(lambda x: x * 2, [7]) == [14]


def test_thread_map_preserves_input_order_despite_reverse_completion() -> None:
    # The crosswalk relies on _thread_map returning results positionally aligned
    # with the inputs (each slot's rows land where that slot sat). Prove that
    # holds even when items finish in the *opposite* order they were submitted:
    # a release-chain forces item N-1 to complete first, then N-2, ... then 0,
    # with no sleeps (fully deterministic, no timing flakiness).
    import threading

    n = 5
    gates = [threading.Event() for _ in range(n)]
    completion_order: list[int] = []
    lock = threading.Lock()

    def fn(i: int) -> int:
        gates[i].wait(timeout=5)
        with lock:
            completion_order.append(i)
        if i > 0:
            gates[i - 1].set()  # release the previous item -> reverse cascade
        return i * 10

    gates[n - 1].set()  # kick off the highest index first
    out = _thread_map(fn, list(range(n)))

    assert out == [i * 10 for i in range(n)]  # results stay in INPUT order
    assert completion_order == list(reversed(range(n)))  # ...though they finished reversed


# ===========================================================================
# Pure merge builders
# ===========================================================================


def _team(norm: str, tid: Any, name: str, abbr: str) -> dict[str, Any]:
    return {"norm_key": norm, "team_id": tid, "name": name, "abbreviation": abbr}


def test_merge_teams_full_and_partial_matches() -> None:
    espn = [
        _team("ohio state buckeyes", 194, "Ohio State Buckeyes", "OSU"),
        _team("michigan wolverines", 130, "Michigan Wolverines", "MICH"),
    ]
    fox = [
        _team("ohio state buckeyes", "25", "OHIO STATE BUCKEYES", "OSU"),
        _team("akron zips", "1", "AKRON ZIPS", "AKR"),  # fox-only
    ]
    yahoo = [
        _team("ohio state buckeyes", "ncaaf.t.194", "Ohio State Buckeyes", "OSU"),
        _team("toledo rockets", "ncaaf.t.99", "Toledo Rockets", "TOL"),  # yahoo-only
    ]
    rows = _merge_teams(espn, fox, yahoo)
    by = {r["norm_key"]: r for r in rows}

    assert by["ohio state buckeyes"]["matched_sources"] == "espn+fox+yahoo"
    assert by["ohio state buckeyes"]["fox_team_id"] == "25"
    assert by["ohio state buckeyes"]["yahoo_team_id"] == "ncaaf.t.194"
    # espn-only
    assert by["michigan wolverines"]["matched_sources"] == "espn"
    assert by["michigan wolverines"]["fox_team_id"] is None
    # fox-only and yahoo-only rows appended
    assert by["akron zips"]["matched_sources"] == "fox"
    assert by["akron zips"]["espn_team_id"] is None
    assert by["toledo rockets"]["matched_sources"] == "yahoo"
    assert len(rows) == 4


def test_merge_teams_empty_inputs() -> None:
    assert _merge_teams([], [], []) == []


def _game(mk: str, gid: Any, home: str, away: str, date: str, **extra: Any) -> dict[str, Any]:
    base = {
        "matchup_key": mk,
        "game_id": gid,
        "home_team": home,
        "away_team": away,
        "date": date,
        "home_norm": _norm_team(home),
        "away_norm": _norm_team(away),
    }
    base.update(extra)
    return base


def test_merge_schedule_matches_on_unordered_pair() -> None:
    # ESPN lists OSU as home; Fox & Yahoo list Akron as home. Each side derives
    # its own key from its own (oppositely-ordered) names -> the keys must still
    # be equal for the three-way merge to join them, which is the property tested.
    espn_mk = _matchup_key(_norm_team("Ohio State Buckeyes"), _norm_team("Akron Zips"))
    other_mk = _matchup_key(_norm_team("Akron Zips"), _norm_team("Ohio State Buckeyes"))
    assert espn_mk == other_mk, "order-independent key precondition"
    espn = [_game(espn_mk, 401752687, "Ohio State Buckeyes", "Akron Zips", "2024-08-31")]
    fox = [_game(other_mk, "41999", "Akron Zips", "Ohio State Buckeyes", "2024-08-31")]
    yahoo = [
        _game(
            other_mk,
            "ncaaf.g.202408310194",
            "Akron Zips",
            "Ohio State Buckeyes",
            "2024-08-31",
            global_game_id="ncaaf.g.123",
        )
    ]
    rows = _merge_schedule(espn, fox, yahoo)
    assert len(rows) == 1
    assert rows[0]["matched_sources"] == "espn+fox+yahoo"
    assert rows[0]["espn_game_id"] == 401752687
    assert rows[0]["fox_game_id"] == "41999"
    assert rows[0]["yahoo_game_id"] == "ncaaf.g.202408310194"
    assert rows[0]["yahoo_global_game_id"] == "ncaaf.g.123"


def test_merge_schedule_fox_only_games_are_dropped() -> None:
    # A Fox segment spans a whole phase, so a fox-only game (no ESPN/Yahoo match)
    # is a different week's game -> it must NOT be appended. Yahoo-only games ARE.
    espn = [_game("a|b", 1, "A", "B", "2024-01-01")]
    fox = [_game("a|b", "f1", "A", "B", "2024-01-01"), _game("x|z", "f2", "X", "Z", "2024-01-01")]
    yahoo = [_game("c|d", "y", "C", "D", "2024-01-01")]
    rows = _merge_schedule(espn, fox, yahoo)
    by_src = sorted(r["matched_sources"] for r in rows)
    assert by_src == ["espn+fox", "yahoo"]  # fox-only "x|z" dropped; yahoo-only "c|d" kept
    espn_row = next(r for r in rows if r["espn_game_id"] == 1)
    assert espn_row["fox_game_id"] == "f1"


# ---- full-season (date-aware) merge -------------------------------------------------


def test_date_dist() -> None:
    assert cw._date_dist("2024-09-28", "2024-09-30") == 2
    assert cw._date_dist("2024-09-28T20:00Z", "2024-09-28") == 0  # tolerates ISO suffix
    assert cw._date_dist(None, "2024-01-01") == 10**6
    assert cw._date_dist("garbage", "2024-01-01") == 10**6


def test_pick_match_prefers_exact_then_nearest() -> None:
    cands = [{"date": "2024-09-28", "game_id": "a"}, {"date": "2024-12-07", "game_id": "b"}]
    assert cw._pick_match(cands, "2024-12-07")["game_id"] == "b"  # exact date
    assert cw._pick_match(cands, "2024-12-05")["game_id"] == "b"  # nearest date
    assert cw._pick_match([], "x") is None
    assert cw._pick_match([{"game_id": "z"}], None)["game_id"] == "z"  # sole candidate


def test_merge_schedule_full_rematch_disambiguated_by_date() -> None:
    # Georgia and Alabama meet twice (regular game + SEC championship). The
    # date-aware merge must pair each ESPN game with the same-date Fox/Yahoo game.
    mk = _matchup_key("alabama crimson tide", "georgia bulldogs")
    espn = [
        _game(mk, 1, "Alabama Crimson Tide", "Georgia Bulldogs", "2024-09-28"),
        _game(mk, 2, "Georgia Bulldogs", "Alabama Crimson Tide", "2024-12-07"),
    ]
    fox = [_game(mk, "f1", "A", "B", "2024-09-28"), _game(mk, "f2", "B", "A", "2024-12-07")]
    yahoo = [_game(mk, "y1", "A", "B", "2024-09-28"), _game(mk, "y2", "B", "A", "2024-12-07")]
    rows = cw._merge_schedule_full(espn, fox, yahoo)
    by_espn = {r["espn_game_id"]: r for r in rows if r["espn_game_id"] is not None}
    assert by_espn[1]["fox_game_id"] == "f1" and by_espn[1]["yahoo_game_id"] == "y1"
    assert by_espn[2]["fox_game_id"] == "f2" and by_espn[2]["yahoo_game_id"] == "y2"


def test_merge_schedule_full_graceful_and_yahoo_only() -> None:
    espn = [_game("a|b", 1, "A", "B", "2024-09-01")]  # no Fox match -> graceful null
    fox = [_game("x|z", "f9", "X", "Z", "2024-12-30")]  # fox-only -> dropped
    yahoo = [_game("a|b", "y1", "A", "B", "2024-09-01"), _game("c|d", "y2", "C", "D", "2024-09-01")]
    rows = cw._merge_schedule_full(espn, fox, yahoo)
    by_src = sorted(r["matched_sources"] for r in rows)
    assert by_src == ["espn+yahoo", "yahoo"]  # espn game (fox null) + yahoo-only "c|d"; fox-only dropped
    assert next(r for r in rows if r["espn_game_id"] == 1)["fox_game_id"] is None


def test_merge_rosters_name_jersey_and_conflict() -> None:
    espn = [
        {
            "person_key": "c j stroud",
            "jersey_key": "7",
            "athlete_id": 4432,
            "name": "C.J. Stroud",
            "jersey": "7",
            "position": "QB",
        },
        {
            "person_key": "marvin harrison jr",
            "jersey_key": "18",
            "athlete_id": 4433,
            "name": "Marvin Harrison Jr.",
            "jersey": "18",
            "position": "WR",
        },
        {
            "person_key": "espn only",
            "jersey_key": "",
            "athlete_id": 1,
            "name": "Espn Only",
            "jersey": None,
            "position": "RB",
        },
    ]
    fox = [
        {
            "person_key": "c j stroud",
            "jersey_key": "7",
            "athlete_id": "f7",
            "name": "C.J. Stroud",
            "jersey": "7",
            "position": "QB",
        },
        {
            "person_key": "marvin harrison jr",
            "jersey_key": "80",
            "athlete_id": "f80",
            "name": "Marvin Harrison Jr.",
            "jersey": "80",
            "position": "WR",
        },
        {
            "person_key": "fox only",
            "jersey_key": "",
            "athlete_id": "fx",
            "name": "Fox Only",
            "jersey": None,
            "position": "OL",
        },
    ]
    rows = _merge_rosters(espn, fox, [])
    by = {r["person_key"]: r for r in rows}
    assert by["c j stroud"]["match_method"] == "name_jersey"
    assert by["c j stroud"]["matched_sources"] == "espn+fox"
    assert by["marvin harrison jr"]["match_method"] == "name_jersey_conflict"
    assert by["espn only"]["match_method"] == "unmatched"
    assert by["fox only"]["match_method"] == "unmatched"
    assert by["fox only"]["espn_athlete_id"] is None

    unkeyed = {**fox[-1], "person_key": ""}
    retained = _merge_rosters(espn, [*fox[:-1], unkeyed], [])
    assert [(r["fox_athlete_id"], r["matched_sources"]) for r in retained if r["fox_athlete_id"] == "fx"] == [
        ("fx", "fox")
    ]


def test_merge_rosters_name_only_when_no_jersey() -> None:
    espn = [
        {
            "person_key": "seuseu alofaituli",
            "jersey_key": "",
            "athlete_id": 9,
            "name": "Seuseu Alofaituli",
            "jersey": None,
            "position": "OL",
        }
    ]
    fox = [
        {
            "person_key": "seuseu alofaituli",
            "jersey_key": "",
            "athlete_id": "f9",
            "name": "Seuseu Alofaituli",
            "jersey": None,
            "position": "OL",
        }
    ]
    rows = _merge_rosters(espn, fox, [])
    assert rows[0]["match_method"] == "name"


def _player(name: str, jersey: str, athlete_id: Any) -> dict[str, Any]:
    return {
        "person_key": cw._norm_person(name),
        "jersey_key": jersey,
        "athlete_id": athlete_id,
        "name": name,
        "jersey": jersey or None,
        "position": None,
    }


def test_merge_rosters_yahoo_name_jersey_then_unique_name() -> None:
    espn = [
        _player("John Smith", "5", 1),
        _player("John Smith", "9", 2),
        _player("Al Jones", "1", 3),  # jersey changed on Yahoo, name unique -> name-only match
    ]
    yahoo = [
        _player("John Smith", "9", "y9"),
        _player("John Smith", "12", "y12"),  # jersey matches neither ESPN John Smith -> no guess
        _player("Al Jones Jr.", "2", "yaj"),
    ]
    rows = _merge_rosters(espn, [], yahoo)
    by_espn = {r["espn_athlete_id"]: r for r in rows if r["espn_athlete_id"] is not None}
    assert by_espn[2]["yahoo_athlete_id"] == "y9"
    assert by_espn[1]["yahoo_athlete_id"] is None
    assert by_espn[3]["yahoo_athlete_id"] == "yaj"
    yahoo_only = [r["yahoo_athlete_id"] for r in rows if r["matched_sources"] == "yahoo"]
    assert yahoo_only == ["y12"]


def test_merge_rosters_yahoo_ambiguous_name_jersey_never_first_hit() -> None:
    # two Yahoo players share name AND jersey -> neither attaches (no roster-order guess)
    rows = _merge_rosters(
        [_player("John Smith", "5", 1)], [], [_player("John Smith", "5", "ya"), _player("John Smith", "5", "yb")]
    )
    assert next(r for r in rows if r["espn_athlete_id"] == 1)["yahoo_athlete_id"] is None
    assert sorted(r["yahoo_athlete_id"] for r in rows if r["matched_sources"] == "yahoo") == ["ya", "yb"]
    # same on the anchor side: two ESPN players share name + jersey
    rows = _merge_rosters(
        [_player("John Smith", "5", 1), _player("John Smith", "5", 2)], [], [_player("John Smith", "5", "ya")]
    )
    assert all(r["yahoo_athlete_id"] is None for r in rows if r["espn_athlete_id"] is not None)


def test_merge_rosters_yahoo_uses_fox_jersey_when_espn_has_none() -> None:
    espn = [_player("Al Jones", "", 3)]
    fox = [_player("Al Jones", "4", "f4")]
    yahoo = [_player("Al Jones", "4", "y4"), _player("Al Jones", "8", "y8")]  # name alone is ambiguous
    rows = _merge_rosters(espn, fox, yahoo)
    row = next(r for r in rows if r["espn_athlete_id"] == 3)
    assert row["fox_athlete_id"] == "f4" and row["yahoo_athlete_id"] == "y4"
    assert row["espn_jersey"] is None  # the borrowed jersey is for matching only


def test_yahoo_team_ids_from_captured_directories(monkeypatch: pytest.MonkeyPatch) -> None:
    """Match ESPN's school and mascot to Yahoo's full name, including the FCS lookup."""
    from pathlib import Path

    import sportsdataverse.cfb.cfb_yahoo_ext as yahoo

    fixtures = Path(__file__).resolve().parents[1] / "fixtures"
    teams = pl.read_parquet(fixtures / "cfb_projection" / "teams_2023.parquet")
    directory = json.loads((fixtures / "yahoo" / "shangrila_league_teams_ncaaf.json").read_text(encoding="utf-8"))

    def espn_directory(groups: int | None) -> pl.DataFrame:
        division = "fcs" if groups == 81 else "fbs"
        return teams.filter(pl.col("classification") == division).select(
            "team_id", pl.concat_str("school", "mascot", separator=" ").alias("team_display_name")
        )

    monkeypatch.setattr(cw, "espn_cfb_teams", espn_directory)
    monkeypatch.setattr(yahoo, "_get", lambda *args, **kwargs: directory)
    assert cw._yahoo_team_id(228, 2025) == "ncaaf.t.1"  # Clemson
    assert cw._yahoo_team_id("149", 2025) == "ncaaf.t.116"  # Montana
    assert cw._yahoo_team_id(333, 2025) is None  # Alabama is absent from the capture


def test_yahoo_team_id_falls_back_to_fcs_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []

    def fake_teams(groups: Any = None, **k: Any) -> pl.DataFrame:
        calls.append(groups)
        if groups == 81:
            return pl.DataFrame(
                {"team_id": [2], "team_location": ["Montana"], "team_display_name": ["Montana Grizzlies"]}
            )
        return pl.DataFrame(
            {"team_id": [194], "team_location": ["Ohio State"], "team_display_name": ["Ohio State Buckeyes"]}
        )

    monkeypatch.setattr(cw, "espn_cfb_teams", fake_teams)
    monkeypatch.setattr(
        cw,
        "yahoo_cfb_teams",
        lambda season, week, **k: pl.DataFrame({"team_id": ["ncaaf.t.200"], "full_name": ["Montana Grizzlies"]}),
    )
    assert cw._yahoo_team_id(2, 2026) == "ncaaf.t.200"
    assert calls == [None, 81]


def test_merge_odds_matches_to_espn() -> None:
    mk = _matchup_key("ohio state buckeyes", "akron zips")
    events = [
        {
            "matchup_key": mk,
            "event_id": "abc123",
            "commence_time": "2024-08-31T23:30:00Z",
            "home_team": "Ohio State Buckeyes",
            "away_team": "Akron Zips",
        }
    ]
    games = [{"matchup_key": mk, "game_id": 401752687, "date": "2024-08-31"}]
    rows = _merge_odds(events, games)
    assert rows[0]["odds_event_id"] == "abc123"
    assert rows[0]["espn_game_id"] == 401752687
    assert rows[0]["matched_sources"] == "odds+espn"


def test_merge_odds_unmatched_event() -> None:
    events = [{"matchup_key": "x|y", "event_id": "e1", "commence_time": None, "home_team": "X", "away_team": "Y"}]
    rows = _merge_odds(events, [])
    assert rows[0]["espn_game_id"] is None
    assert rows[0]["matched_sources"] == "odds"


# ===========================================================================
# Materialization
# ===========================================================================


def test_materialize_empty_keeps_schema() -> None:
    for schema in (_TEAMS_SCHEMA, _SCHEDULE_SCHEMA, _ODDS_SCHEMA, _ROSTER_SCHEMA):
        df = _materialize([], schema, return_as_pandas=False)
        assert df.height == 0
        assert df.columns == list(schema)


def test_materialize_coerces_int_ids_and_pandas_path() -> None:
    rows = [{"norm_key": "x", "espn_team_id": "194", "fox_team_id": 25}]
    df = _materialize(rows, _TEAMS_SCHEMA, return_as_pandas=False)
    assert df.schema["espn_team_id"] == pl.Int64
    assert df["espn_team_id"][0] == 194  # str -> int coercion
    assert df.schema["fox_team_id"] == pl.Utf8
    assert df["fox_team_id"][0] == "25"  # int -> str
    pdf = _materialize(rows, _TEAMS_SCHEMA, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)


def test_materialize_bad_int_becomes_null() -> None:
    rows = [{"espn_team_id": "not-an-int"}]
    df = _materialize(rows, _TEAMS_SCHEMA, return_as_pandas=False)
    assert df["espn_team_id"][0] is None


# ===========================================================================
# Network adapters (monkeypatched providers -> no network)
# ===========================================================================


def test_espn_team_dir_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame(
        {
            "team_id": [194],
            "team_abbreviation": ["OSU"],
            "team_display_name": ["Ohio State Buckeyes"],
            "team_location": ["Ohio State"],
            "team_name": ["Buckeyes"],
        }
    )
    monkeypatch.setattr(cw, "espn_cfb_teams", lambda **k: fake)
    out = cw._espn_team_dir()
    assert out == [
        {"norm_key": "ohio state buckeyes", "team_id": 194, "name": "Ohio State Buckeyes", "abbreviation": "OSU"}
    ]


def test_fox_team_dir_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame(
        {
            "fox_team_id": ["25"],
            "abbreviation": ["OSU"],
            "name": ["OHIO STATE BUCKEYES"],
            "slug": ["ohio-state-buckeyes"],
            "color": ["1"],
            "logo_url": ["u"],
        }
    )
    monkeypatch.setattr(cw, "fox_cfb_teams", lambda **k: fake)
    out = cw._fox_team_dir()
    assert out == [
        {"norm_key": "ohio state buckeyes", "team_id": "25", "name": "OHIO STATE BUCKEYES", "abbreviation": "OSU"}
    ]


def test_yahoo_team_dir_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame(
        {
            "team_id": ["ncaaf.t.194"],
            "abbreviation": ["OSU"],
            "display_name": ["Ohio State"],
            "full_name": ["Ohio State Buckeyes"],
        }
    )
    monkeypatch.setattr(cw, "yahoo_cfb_teams", lambda season, week, **k: fake)
    out = cw._yahoo_team_dir(2024, 1)
    assert out[0]["norm_key"] == "ohio state buckeyes"
    assert out[0]["team_id"] == "ncaaf.t.194"


def test_espn_games_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame(
        {
            "game_id": [401752687],
            "date": ["2024-08-31T23:30Z"],
            "home_display_name": ["Ohio State Buckeyes"],
            "away_display_name": ["Akron Zips"],
        }
    )
    monkeypatch.setattr(cw, "espn_cfb_schedule", lambda **k: fake)
    out = cw._espn_games(2024, 1, 2)
    assert out[0]["game_id"] == 401752687
    assert out[0]["date"] == "2024-08-31"
    assert out[0]["matchup_key"] == _matchup_key("ohio state buckeyes", "akron zips")


def test_yahoo_games_projection_on_a_real_capture(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Recorded shangrila responses for 2025 week 5 (tests/fixtures/yahoo/README.md),
    # through the real yahoo_cfb_scoreboard: ids from leagueGameIdsByDate, teams from
    # scoreboardGame. Dates are UTC, so the 20:00 Central kickoff is 2025-09-27.
    import json
    from pathlib import Path

    import sportsdataverse.cfb.cfb_yahoo_ext as yahoo

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "yahoo"
    by_query = {
        "leagueGameIdsByDate": "shangrila_league_game_ids_by_date_ncaaf_2025_w5.json",
        "scoreboardGame": "shangrila_scoreboard_game_ncaaf_2025_w5.json",
    }
    monkeypatch.setattr(
        yahoo,
        "_get",
        lambda url, **k: json.loads((fix / by_query[url.rsplit("/", 1)[-1]]).read_text(encoding="utf-8")),
    )
    out = {r["game_id"]: r for r in cw._yahoo_games(2025, 5)}
    assert sorted(out) == [
        "ncaaf.g.202509250099",
        "ncaaf.g.202509260008",
        "ncaaf.g.202509260058",
    ]
    asu = out["ncaaf.g.202509260058"]
    assert asu["matchup_key"] == _matchup_key("arizona state sun devils", "tcu horned frogs")
    assert (asu["home_team"], asu["away_team"], asu["date"]) == (
        "Arizona State Sun Devils",
        "TCU Horned Frogs",
        "2025-09-27",
    )
    assert out["ncaaf.g.202509250099"]["date"] == "2025-09-25"  # 18:30 Central stays on the day
    assert all(r["global_game_id"] is None for r in out.values())  # editorial-only id, no shangrila counterpart


def test_yahoo_games_team_name_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    # A game can carry a team with no name. The adapter must degrade gracefully, not crash.
    board = pl.DataFrame(
        {
            "game_id": ["ncaaf.g.1"],
            "start_time": ["2024-08-31T18:30:00-05:00"],
            "home_team": ["Ohio State Buckeyes"],
            "away_team": [None],
        },
        schema_overrides={"away_team": pl.Utf8},
    )
    monkeypatch.setattr(cw, "yahoo_cfb_scoreboard", lambda season, week, **k: board)
    out = cw._yahoo_games(2024, 1)
    assert out[0]["away_team"] is None
    assert out[0]["home_team"] == "Ohio State Buckeyes"
    # only the resolvable side contributes to the (single-team) matchup key
    assert out[0]["matchup_key"] == "ohio state buckeyes"


def test_yahoo_games_drops_tbd_slots_and_dates_a_tba_kickoff(monkeypatch: pytest.MonkeyPatch) -> None:
    # Live 2026 week 13: shangrila lists unscheduled postseason slots as "TBD @ TBD"
    # (team id ncaaf.t.0 both sides) and a TBA kickoff with start_time null. The
    # editorial feed listed neither slot; the TBA game keeps its date from start_date.
    board = pl.DataFrame(
        {
            "game_id": ["ncaaf.g.202611289905", "ncaaf.g.202611280073", "ncaaf.g.202612040112"],
            "start_time": [None, None, "2026-12-04T19:00:00-06:00"],
            "start_date": ["2026-11-28-06:00", "2026-11-28-06:00", "2026-12-04-06:00"],
            "home_team_id": ["ncaaf.t.0", "ncaaf.t.73", "ncaaf.t.112"],
            "away_team_id": ["ncaaf.t.0", "ncaaf.t.70", "ncaaf.t.0"],
            "home_team": ["TBD TBD", "Alabama Crimson Tide", "Boise State Broncos"],
            "away_team": ["TBD TBD", "Auburn Tigers", "TBD TBD"],
        },
        schema_overrides={"start_time": pl.Utf8},
    )
    monkeypatch.setattr(cw, "yahoo_cfb_scoreboard", lambda season, week, **k: board)
    out = cw._yahoo_games(2026, 13)
    assert [(r["game_id"], r["date"]) for r in out] == [
        ("ncaaf.g.202611280073", "2026-11-28"),
        ("ncaaf.g.202612040112", "2026-12-05"),  # 19:00 Central is the next UTC day
    ]
    # one undecided side is nulled, as the editorial feed had it: keyed on Boise State alone
    assert (out[1]["matchup_key"], out[1]["away_team"]) == ("boise state broncos", None)


def test_yahoo_season_games_raises_when_every_week_is_empty_or_404(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 2026-11-20: the editorial feed answered 404 for every week, each 404 counted as
    # "no games", and the crosswalk published with zero Yahoo ids. Never again.
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError
    from sportsdataverse.errors import NoDataError

    def gone(season: int, week: int, **k: Any) -> list:
        raise NoDataError("graphite-secure.sports.yahoo.com/... answered HTTP 404")

    monkeypatch.setattr(cw, "_yahoo_games", gone)
    with pytest.raises(
        CrosswalkSourceError,
        match=r"yahoo_cfb_scoreboard\(season=2024\): every week 1-23",
    ):
        cw._yahoo_season_games(2024)
    monkeypatch.setattr(cw, "_yahoo_games", lambda season, week, **k: [])
    with pytest.raises(CrosswalkSourceError, match="empty or 404"):
        cw._yahoo_season_games(2024)
    # one week with games is a season, the rest empty or 404
    monkeypatch.setattr(
        cw,
        "_yahoo_games",
        lambda season, week, **k: [{"game_id": "g", "matchup_key": "a|b"}] if week == 2 else gone(season, week),
    )
    assert [r["game_id"] for r in cw._yahoo_season_games(2024)] == ["g"]


def test_fox_games_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame(
        {
            "game_id": ["41999"],
            "date": ["2024-08-31T20:00:00Z"],
            "home_team": ["Ohio State Buckeyes"],
            "away_team": ["Akron Zips"],
        }
    )
    captured: dict[str, Any] = {}

    def fake_sched(*, segment_id: str, **k: Any) -> pl.DataFrame:
        captured["segment_id"] = segment_id
        return fake

    monkeypatch.setattr(cw, "fox_cfb_schedule", fake_sched)
    out = cw._fox_games(2024, 5)
    # the adapter fetches exactly the regular-season week segment ("-1" suffix)
    assert captured["segment_id"] == "2024-5-1"
    assert out[0]["game_id"] == "41999"
    assert out[0]["date"] == "2024-08-31"
    assert out[0]["matchup_key"] == _matchup_key("ohio state buckeyes", "akron zips")


def test_fox_games_surfaces_a_failed_fetch(monkeypatch: pytest.MonkeyPatch) -> None:
    # A failed Fox fetch is not "no Fox games": it raises instead of leaving every
    # fox_* column null in a well-formed result (was: swallowed into []).
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError
    from sportsdataverse.errors import AssetFetchError

    def boom(*a: Any, **k: Any) -> pl.DataFrame:
        raise AssetFetchError("api.foxsports.com/bifrost/v1/cfb/... answered HTTP 503")

    monkeypatch.setattr(cw, "fox_cfb_schedule", boom)
    with pytest.raises(CrosswalkSourceError, match="fox_cfb_schedule"):
        cw._fox_games(2024, 1)
    with pytest.raises(CrosswalkSourceError, match="fox_cfb_schedule"):
        cw._fox_season_games(2024)


def test_fox_games_404_is_no_fox_games(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.errors import NoDataError

    def gone(*a: Any, **k: Any) -> pl.DataFrame:
        raise NoDataError("api.foxsports.com/bifrost/v1/cfb/league/scores-segment/2024-1-1 answered HTTP 404")

    monkeypatch.setattr(cw, "fox_cfb_schedule", gone)
    assert cw._fox_games(2024, 1) == []
    assert cw._fox_season_games(2024) == []


def test_weekly_loops_raise_on_any_failed_week(monkeypatch: pytest.MonkeyPatch) -> None:
    # The season is a join spine: one failed week raises, it is never skipped
    # (a skipped week dropped its rows from one nightly build and not the next).
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError
    from sportsdataverse.errors import AssetFetchError, NoDataError

    def some(season: int, week: int, **k: Any) -> list:
        if week == 3:
            raise AssetFetchError("graphite-secure.sports.yahoo.com/... answered HTTP 503")
        if week == 4:
            raise NoDataError("graphite-secure.sports.yahoo.com/... answered HTTP 404")
        return [{"game_id": f"g{week}", "matchup_key": "a|b"}]

    monkeypatch.setattr(cw, "_yahoo_games", some)
    with pytest.raises(CrosswalkSourceError, match=r"yahoo_cfb_scoreboard\(season=2024 week=3\)"):
        cw._yahoo_season_games(2024)

    monkeypatch.setattr(cw, "_yahoo_games", lambda season, week, **k: some(season, 1 if week == 3 else week))
    rows = cw._yahoo_season_games(2024)  # a 404 week is "no games", not a failure
    assert len(rows) == 21 and "g4" not in {r["game_id"] for r in rows}  # weeks 1+3 share g1

    # ESPN: a failed calendar raises (no default-slot stand-in), as does a failed week.
    monkeypatch.setattr(cw, "espn_cfb_calendar", lambda **k: (_ for _ in ()).throw(AssetFetchError("cal 503")))
    with pytest.raises(CrosswalkSourceError, match="espn_cfb_calendar"):
        cw._espn_season_games(2024)
    monkeypatch.setattr(cw, "espn_cfb_calendar", lambda **k: (_ for _ in ()).throw(NoDataError("cal 404")))
    monkeypatch.setattr(cw, "espn_cfb_schedule", lambda **k: (_ for _ in ()).throw(AssetFetchError("sched 503")))
    with pytest.raises(CrosswalkSourceError, match="espn_cfb_schedule"):
        cw._espn_season_games(2024)


def test_espn_weeks_all_failing_raise_even_when_the_calendar_answered(monkeypatch: pytest.MonkeyPatch) -> None:
    # Review repro: an answered calendar shared the weeks' tally, so every week
    # rate-limited (429) still came back as a well-formed empty season ([]).
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError
    from sportsdataverse.errors import AssetFetchError

    calendar = pl.DataFrame({"week": ["1", "2", "1"], "season_type": ["2", "2", "3"]})
    monkeypatch.setattr(cw, "espn_cfb_calendar", lambda **k: calendar)

    def rate_limited(**k: Any) -> pl.DataFrame:
        raise AssetFetchError(
            "site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard answered HTTP 429"
        )

    monkeypatch.setattr(cw, "espn_cfb_schedule", rate_limited)
    with pytest.raises(CrosswalkSourceError, match="espn_cfb_schedule"):
        cw._espn_season_games(2024)


def test_fox_cfb_schedule_parses_segment(monkeypatch: pytest.MonkeyPatch) -> None:
    # Exercise the real fox_cfb_schedule parser (home/away resolved via tokens).
    import sportsdataverse.cfb.cfb_fox_ext as fox

    payload = {
        "sectionList": [
            {
                "title": "WEEK 1",
                "events": [
                    {
                        "contentUri": "football/cfb/events/42816",
                        "eventTime": "2025-12-13T20:00:00Z",
                        "statusLine": "FINAL",
                        "entityLink": {
                            "layout": {
                                "tokens": {
                                    "id": "42816",
                                    "homeUri": "football/cfb/teams/62",
                                    "awayUri": "football/cfb/teams/47",
                                }
                            }
                        },
                        "upperTeam": {
                            "uri": "football/cfb/teams/47",
                            "stackedNameTop": "Army",
                            "stackedNameBottom": "Black Knights",
                        },
                        "lowerTeam": {
                            "uri": "football/cfb/teams/62",
                            "stackedNameTop": "Navy",
                            "stackedNameBottom": "Midshipmen",
                        },
                    }
                ],
            }
        ]
    }
    monkeypatch.setattr(fox, "_fox_get", lambda path, **k: payload)
    df = fox.fox_cfb_schedule(segment_id="2025-bowls-2")
    row = df.row(0, named=True)
    assert row["game_id"] == "42816"
    assert row["home_team"] == "Navy Midshipmen" and row["home_team_id"] == "62"
    assert row["away_team"] == "Army Black Knights" and row["away_team_id"] == "47"
    assert row["week_label"] == "WEEK 1" and row["segment_id"] == "2025-bowls-2"


def test_fox_segment_ids_enumerates_and_remaps_season(monkeypatch: pytest.MonkeyPatch) -> None:
    import sportsdataverse.cfb.cfb_fox_ext as fox

    main = {
        "selectionGroupList": [
            {"title": "REGULAR SEASON", "selectionList": [{"id": "2030-1-1"}, {"id": "2030-2-1"}]},
            {"title": "Bowls", "selectionList": [{"id": "2030-bowls-2"}]},
        ]
    }
    cfp_main = {"selectionGroupList": [{"title": "Bowls", "selectionList": [{"id": "2030-cfp-2"}]}]}
    monkeypatch.setattr(
        fox, "_fox_get", lambda path, params=None, **k: cfp_main if (params or {}).get("groupId") == "cfp" else main
    )
    # enumerated for a *different* season -> prefix remapped to 2024, deduped, ordered
    ids = fox._fox_segment_ids(2024, "2")
    assert ids == ["2024-1-1", "2024-2-1", "2024-bowls-2", "2024-cfp-2"]


def test_fox_cfb_schedule_full_season_unions_and_dedups(monkeypatch: pytest.MonkeyPatch) -> None:
    import sportsdataverse.cfb.cfb_fox_ext as fox

    main = {"selectionGroupList": [{"selectionList": [{"id": "2025-1-1"}, {"id": "2025-bowls-2"}]}]}
    cfp_main = {"selectionGroupList": [{"selectionList": [{"id": "2025-cfp-2"}]}]}

    def seg(gid: str, *ids: str) -> dict[str, Any]:
        return {
            "sectionList": [
                {
                    "title": "S",
                    "events": [
                        {"entityLink": {"layout": {"tokens": {"id": i}}}, "eventTime": "2025-01-01T00:00Z"} for i in ids
                    ],
                }
            ]
        }

    payloads = {
        "cfb/league/scores-segment/2025-1-1": seg("w1", "100", "101"),
        "cfb/league/scores-segment/2025-bowls-2": seg("b", "900", "901"),
        "cfb/league/scores-segment/2025-cfp-2": seg("c", "900"),  # 900 overlaps bowls -> deduped
    }

    def fake_get(path: str, params: Any = None, **k: Any) -> dict[str, Any]:
        if path == "cfb/scoreboard/main":
            return cfp_main if (params or {}).get("groupId") == "cfp" else main
        return payloads[path]

    monkeypatch.setattr(fox, "_fox_get", fake_get)
    df = fox.fox_cfb_schedule(2025)
    ids = df["game_id"].to_list()
    assert ids == ["100", "101", "900", "901"]  # cfp's duplicate 900 dropped
    assert df["game_id"].n_unique() == df.height


def _patch_espn_roster(monkeypatch: pytest.MonkeyPatch, frame: pl.DataFrame) -> list[str]:
    """Patch the crosswalk's ESPN roster leg (http fetch + parser) with ``frame``.

    Returns the list the fetched URLs are appended to, so a caller can assert the
    host/scheme actually requested.
    """
    seen: list[str] = []

    def fake_get(url: str, params: Any = None, **kwargs: Any) -> dict[str, Any]:
        seen.append(url)
        return {"athletes": []}

    monkeypatch.setattr(cw, "_get", fake_get)
    monkeypatch.setattr(cw, "parse_team_roster", lambda raw, **k: frame)
    return seen


def test_espn_roster_reads_the_https_host(monkeypatch: pytest.MonkeyPatch) -> None:
    """The roster leg asks ESPN over https like the rest of the module; a real captured
    CFB roster payload runs through the real parser."""
    seen: list[str] = []

    def fake_get(url: str, params: Any = None, **kwargs: Any) -> dict[str, Any]:
        seen.append(url)
        return load_fixture("espn", "team_roster_cfb")

    monkeypatch.setattr(cw, "_get", fake_get)
    out = cw._espn_roster(194)
    assert seen == ["https://site.api.espn.com/apis/site/v2/sports/football/college-football/teams/194/roster"]
    assert out and all(r["person_key"] and r["athlete_id"] is not None for r in out)


def test_espn_roster_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame({"id": [4432], "full_name": ["C.J. Stroud"], "jersey": ["7"], "position_abbreviation": ["QB"]})
    _patch_espn_roster(monkeypatch, fake)
    out = cw._espn_roster(194)
    assert out == [
        {
            "person_key": "cj stroud",
            "jersey_key": "7",
            "athlete_id": 4432,
            "name": "C.J. Stroud",
            "jersey": "7",
            "position": "QB",
        }
    ]


def test_fox_roster_projection_no_jersey_column(monkeypatch: pytest.MonkeyPatch) -> None:
    # real Fox roster has OFFENSE/POS/CLS/HT/WT -> no jersey number
    fake = pl.DataFrame(
        {
            "athlete_id": ["f9"],
            "player": ["Seuseu Alofaituli"],
            "pos": ["OL"],
            "cls": ["FR"],
            "ht": ["6'2\""],
            "wt": ["290 lbs"],
        }
    )
    monkeypatch.setattr(cw, "fox_cfb_team_roster", lambda tid, **k: fake)
    out = cw._fox_roster(25)
    assert out[0]["athlete_id"] == "f9"
    assert out[0]["person_key"] == "seuseu alofaituli"
    assert out[0]["jersey_key"] == ""  # no jersey column -> empty
    assert out[0]["position"] == "OL"


def test_odds_events_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = pl.DataFrame(
        {
            "id": ["abc"],
            "sport_key": ["americanfootball_ncaaf"],
            "commence_time": ["2024-08-31T23:30:00Z"],
            "home_team": ["Ohio State Buckeyes"],
            "away_team": ["Akron Zips"],
        }
    )
    from sportsdataverse import odds

    monkeypatch.setattr(odds, "toa_sports_events", lambda **k: fake)
    out = cw._odds_events("americanfootball_ncaaf")
    assert out[0]["event_id"] == "abc"
    assert out[0]["date"] == "2024-08-31"
    assert out[0]["matchup_key"] == _matchup_key("ohio state buckeyes", "akron zips")


# ===========================================================================
# Public API end-to-end (monkeypatched -> offline)
# ===========================================================================


def test_cfb_teams_crosswalk_end_to_end(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        cw,
        "espn_cfb_teams",
        lambda **k: pl.DataFrame(
            {"team_id": [194], "team_abbreviation": ["OSU"], "team_display_name": ["Ohio State Buckeyes"]}
        ),
    )
    monkeypatch.setattr(
        cw,
        "fox_cfb_teams",
        lambda **k: pl.DataFrame({"fox_team_id": ["25"], "abbreviation": ["OSU"], "name": ["OHIO STATE BUCKEYES"]}),
    )
    monkeypatch.setattr(
        cw,
        "yahoo_cfb_teams",
        lambda season, week, **k: pl.DataFrame(
            {
                "team_id": ["ncaaf.t.194"],
                "abbreviation": ["OSU"],
                "full_name": ["Ohio State Buckeyes"],
                "display_name": ["Ohio State"],
            }
        ),
    )
    df = cfb_teams_crosswalk(season=2024)
    assert isinstance(df, pl.DataFrame)
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["espn_team_id"] == 194 and row["fox_team_id"] == "25" and row["yahoo_team_id"] == "ncaaf.t.194"
    assert row["matched_sources"] == "espn+fox+yahoo"


def test_resolve_providers() -> None:
    assert cw._resolve_providers(None, ("espn", "fox", "yahoo")) == {"espn", "fox", "yahoo"}
    assert cw._resolve_providers(("ESPN", "Fox"), ("espn", "fox", "yahoo")) == {"espn", "fox"}  # case-insensitive
    with pytest.raises(ValueError):
        cw._resolve_providers(("espn", "nbc"), ("espn", "fox", "yahoo"))  # unknown
    with pytest.raises(ValueError):
        cw._resolve_providers((), ("espn", "fox", "yahoo"))  # empty selection


def test_cfb_teams_crosswalk_providers_pairwise(monkeypatch: pytest.MonkeyPatch) -> None:
    # providers=("espn","fox") must NOT fetch Yahoo, and yields espn<->fox only.
    monkeypatch.setattr(
        cw,
        "espn_cfb_teams",
        lambda **k: pl.DataFrame(
            {"team_id": [194], "team_abbreviation": ["OSU"], "team_display_name": ["Ohio State Buckeyes"]}
        ),
    )
    monkeypatch.setattr(
        cw,
        "fox_cfb_teams",
        lambda **k: pl.DataFrame({"fox_team_id": ["25"], "abbreviation": ["OSU"], "name": ["OHIO STATE BUCKEYES"]}),
    )

    def boom_yahoo(season: int, week: int, **k: Any) -> pl.DataFrame:
        raise AssertionError("Yahoo must not be fetched when not selected")

    monkeypatch.setattr(cw, "yahoo_cfb_teams", boom_yahoo)
    df = cfb_teams_crosswalk(season=2024, providers=("espn", "fox"))
    row = df.row(0, named=True)
    assert row["matched_sources"] == "espn+fox"  # Yahoo absent
    assert row["yahoo_team_id"] is None


def test_cfb_schedule_crosswalk_providers_fox_only(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fox-only (no ESPN anchor) must still surface Fox games via the no-anchor path.
    monkeypatch.setattr(
        cw,
        "fox_cfb_schedule",
        lambda **k: pl.DataFrame(
            {
                "game_id": ["41999"],
                "date": ["2024-08-31T20:00Z"],
                "home_team": ["Ohio State Buckeyes"],
                "away_team": ["Akron Zips"],
            }
        ),
    )
    df = cfb_schedule_crosswalk(2024, 5, providers=("fox",))
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["fox_game_id"] == "41999" and row["matched_sources"] == "fox"
    assert row["espn_game_id"] is None and row["yahoo_game_id"] is None


def test_cfb_schedule_crosswalk_week_survives_a_yahoo_404(monkeypatch: pytest.MonkeyPatch) -> None:
    # a 404 week leaves Yahoo's columns null instead of failing the whole call
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError
    from sportsdataverse.errors import AssetFetchError, NoDataError

    monkeypatch.setattr(
        cw,
        "fox_cfb_schedule",
        lambda **k: pl.DataFrame(
            {
                "game_id": ["41999"],
                "date": ["2024-08-31T20:00Z"],
                "home_team": ["Ohio State Buckeyes"],
                "away_team": ["Akron Zips"],
            }
        ),
    )

    def gone(season: int, week: int, **k: Any) -> list:
        raise NoDataError("404")

    monkeypatch.setattr(cw, "yahoo_cfb_scoreboard", gone)
    df = cfb_schedule_crosswalk(2024, 5, providers=("fox", "yahoo"))
    assert df.height == 1 and df.row(0, named=True)["yahoo_game_id"] is None

    def failed(season: int, week: int, **k: Any) -> list:
        raise AssetFetchError("500")

    monkeypatch.setattr(cw, "yahoo_cfb_scoreboard", failed)
    with pytest.raises(CrosswalkSourceError):
        cfb_schedule_crosswalk(2024, 5, providers=("fox", "yahoo"))


def test_cfb_teams_crosswalk_default_season(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def fake_yahoo(season: int, week: int, **k: Any) -> pl.DataFrame:
        seen["season"] = season
        return pl.DataFrame({"team_id": [], "abbreviation": [], "full_name": [], "display_name": []})

    monkeypatch.setattr(
        cw,
        "espn_cfb_teams",
        lambda **k: pl.DataFrame({"team_id": [], "team_abbreviation": [], "team_display_name": []}),
    )
    monkeypatch.setattr(
        cw, "fox_cfb_teams", lambda **k: pl.DataFrame({"fox_team_id": [], "abbreviation": [], "name": []})
    )
    monkeypatch.setattr(cw, "yahoo_cfb_teams", fake_yahoo)
    cfb_teams_crosswalk()  # season=None -> most_recent_cfb_season()
    assert isinstance(seen["season"], int) and seen["season"] >= 2024


def test_cfb_schedule_crosswalk_end_to_end(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        cw,
        "espn_cfb_schedule",
        lambda **k: pl.DataFrame(
            {
                "game_id": [401752687],
                "date": ["2024-08-31T23:30Z"],
                "home_display_name": ["Ohio State Buckeyes"],
                "away_display_name": ["Akron Zips"],
            }
        ),
    )
    board = pl.DataFrame(
        {
            "game_id": ["ncaaf.g.1"],
            "start_time": ["2024-08-31T18:30:00-05:00"],
            "home_team": ["Akron Zips"],
            "away_team": ["Ohio State Buckeyes"],
        }
    )
    monkeypatch.setattr(cw, "yahoo_cfb_scoreboard", lambda season, week, **k: board)
    monkeypatch.setattr(
        cw,
        "fox_cfb_schedule",
        lambda **k: pl.DataFrame(
            {
                "game_id": ["41999"],
                "date": ["2024-08-31T20:00:00Z"],
                "home_team": ["Akron Zips"],
                "away_team": ["Ohio State Buckeyes"],
            }
        ),
    )
    df = cfb_schedule_crosswalk(2024, 1)
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["matched_sources"] == "espn+fox+yahoo"
    assert row["espn_game_id"] == 401752687 and row["fox_game_id"] == "41999"


def test_yahoo_season_games_raises_on_a_week_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError

    def fake_week(season: int, week: int, **k: Any) -> list:
        if week == 5:  # a per-week parser bug fails the season, never drops the week
            raise RuntimeError("yahoo parser bug")
        return []

    monkeypatch.setattr(cw, "_yahoo_games", fake_week)
    with pytest.raises(CrosswalkSourceError, match="RuntimeError: yahoo parser bug"):
        cw._yahoo_season_games(2024)


def test_espn_season_games_default_slots_when_calendar_404s(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.errors import NoDataError

    calls: list = []

    def boom_cal(season: int, **k: Any) -> pl.DataFrame:
        raise NoDataError("no calendar")

    def fake_sched(dates: int, week: int, season_type: int, **k: Any) -> pl.DataFrame:
        calls.append((week, season_type))
        if week == 1 and season_type == 2:
            return pl.DataFrame(
                {
                    "game_id": [1],
                    "date": ["2024-08-31"],
                    "home_display_name": ["Ohio State Buckeyes"],
                    "away_display_name": ["Akron Zips"],
                }
            )
        return pl.DataFrame({"game_id": [], "date": [], "home_display_name": [], "away_display_name": []})

    monkeypatch.setattr(cw, "espn_cfb_calendar", boom_cal)
    monkeypatch.setattr(cw, "espn_cfb_schedule", fake_sched)
    out = cw._espn_season_games(2024)
    # default slots cover regular weeks + bowls (week 1, st 3) + CFP (week 999, st 3)
    assert (16, 2) in calls and (1, 3) in calls and (999, 3) in calls
    assert any(r["game_id"] == 1 for r in out)


def test_cfb_schedule_crosswalk_full_season_end_to_end(monkeypatch: pytest.MonkeyPatch) -> None:
    mk = _matchup_key("ohio state buckeyes", "akron zips")
    monkeypatch.setattr(
        cw,
        "_espn_season_games",
        lambda season, **k: [
            {
                "matchup_key": mk,
                "game_id": 100,
                "date": "2024-08-31",
                "home_team": "Ohio State Buckeyes",
                "away_team": "Akron Zips",
            }
        ],
    )
    monkeypatch.setattr(
        cw,
        "_fox_season_games",
        lambda season, **k: [
            {
                "matchup_key": mk,
                "game_id": "f",
                "date": "2024-08-31",
                "home_team": "Akron Zips",
                "away_team": "Ohio State Buckeyes",
            }
        ],
    )
    monkeypatch.setattr(
        cw,
        "_yahoo_season_games",
        lambda season, **k: [
            {
                "matchup_key": mk,
                "game_id": "y",
                "date": "2024-08-31",
                "home_team": "Akron Zips",
                "away_team": "Ohio State Buckeyes",
            }
        ],
    )
    df = cfb_schedule_crosswalk(2024)  # week omitted -> full season
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["matched_sources"] == "espn+fox+yahoo"
    assert row["espn_game_id"] == 100 and row["fox_game_id"] == "f" and row["yahoo_game_id"] == "y"


def test_cfb_rosters_crosswalk_end_to_end(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_espn_roster(
        monkeypatch,
        pl.DataFrame({"id": [4432], "full_name": ["C.J. Stroud"], "jersey": ["7"], "position_abbreviation": ["QB"]}),
    )
    monkeypatch.setattr(
        cw,
        "fox_cfb_team_roster",
        lambda tid, **k: pl.DataFrame({"athlete_id": ["f7"], "player": ["C.J. Stroud"], "pos": ["QB"], "cls": ["JR"]}),
    )
    # providers=("espn","fox") keeps this offline (no Yahoo player-stats fetch)
    df = cfb_rosters_crosswalk(194, 25, providers=("espn", "fox"))
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["espn_athlete_id"] == 4432 and row["fox_athlete_id"] == "f7"
    assert row["match_method"] == "name"  # Fox has no jersey -> name-only


@pytest.mark.parametrize("yahoo_team_id", ["ncaaf.t.73", None])
def test_cfb_rosters_crosswalk_yahoo_roster_leg(monkeypatch: pytest.MonkeyPatch, yahoo_team_id: Any) -> None:
    """Real captures: ESPN's Alabama roster (2026 preseason) against Yahoo's Alabama
    ``teamRoster`` (2026-10-11, trimmed to 7 entries). Yahoo ids attach by name +
    jersey, then by a unique name (jerseys changed after the ESPN capture); a
    former player (``active: false``) never attaches; an unmatched current Yahoo
    player surfaces as a Yahoo-only row. With ``yahoo_team_id=None`` the Yahoo
    team is found in Yahoo's team directory by name."""
    import sportsdataverse.cfb.cfb_yahoo_ext as yext
    import sportsdataverse.providers.yahoo.yahoo_shangrila as ysh

    monkeypatch.setattr(cw, "_get", lambda url, params=None, **k: load_fixture("espn", "team_roster_cfb"))
    monkeypatch.setattr(
        cw,
        "espn_cfb_teams",
        lambda **k: pl.DataFrame(
            {"team_id": [333], "team_location": ["Alabama"], "team_display_name": ["Alabama Crimson Tide"]}
        ),
    )
    monkeypatch.setattr(
        cw,
        "yahoo_cfb_teams",
        lambda season, week, **k: pl.DataFrame({"team_id": ["ncaaf.t.73"], "full_name": ["Alabama Crimson Tide"]}),
    )
    yahoo_urls: list[str] = []

    def fake_yahoo_get(url: str, params: Any = None, **k: Any) -> dict[str, Any]:
        yahoo_urls.append(url)
        if url.endswith("/teamRoster") and (params or {}).get("teamId") == "ncaaf.t.73":
            return load_fixture("yahoo", "shangrila_team_roster_ncaaf")
        return {}

    monkeypatch.setattr(ysh, "_get", fake_yahoo_get)
    monkeypatch.setattr(yext, "_get", fake_yahoo_get)

    df = cfb_rosters_crosswalk(333, 101, season=2026, providers=("espn", "yahoo"), yahoo_team_id=yahoo_team_id)
    by_espn = {r["espn_athlete_id"]: r["yahoo_athlete_id"] for r in df.iter_rows(named=True) if r["espn_athlete_id"]}
    assert len(by_espn) == 100
    assert by_espn[4692044] == "ncaaf.p.316903"  # Jah-Marien Latham, #20 on both
    assert by_espn[4685507] == "ncaaf.p.333303"  # Keon Sabb, #3 on both (Yahoo also has Brooks at #3)
    assert by_espn[4888707] == "ncaaf.p.337785"  # Danny Lewis Jr., #87 on both
    assert by_espn[5110500] == "ncaaf.p.455512"  # Kevin Riley, ESPN #28 / Yahoo #6 -> unique name
    assert by_espn[5141394] == "ncaaf.p.470421"  # Lotzeir Brooks, ESPN #17 / Yahoo #3 -> unique name
    assert by_espn[5093292] is None  # Cade Carruth: Yahoo lists him only as a former player
    assert sum(v is not None for v in by_espn.values()) == 5
    yahoo_only = df.filter(pl.col("matched_sources") == "yahoo")
    assert yahoo_only["yahoo_athlete_id"].to_list() == ["ncaaf.p.312695"]  # Kedrick Bingley-Jones
    assert any(u.endswith("/teamRoster") for u in yahoo_urls)


def test_cfb_odds_events_crosswalk_end_to_end(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse import odds

    monkeypatch.setattr(
        odds,
        "toa_sports_events",
        lambda **k: pl.DataFrame(
            {
                "id": ["abc"],
                "commence_time": ["2024-08-31T23:30:00Z"],
                "home_team": ["Ohio State Buckeyes"],
                "away_team": ["Akron Zips"],
            }
        ),
    )
    monkeypatch.setattr(
        cw,
        "espn_cfb_schedule",
        lambda **k: pl.DataFrame(
            {
                "game_id": [401752687],
                "date": ["2024-08-31T23:30Z"],
                "home_display_name": ["Ohio State Buckeyes"],
                "away_display_name": ["Akron Zips"],
            }
        ),
    )
    df = cfb_odds_events_crosswalk(season=2024, week=1)
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["odds_event_id"] == "abc" and row["espn_game_id"] == 401752687


# ===========================================================================
# Live smoke tests (gated by SDV_PY_LIVE_TESTS=1)
# ===========================================================================


@skip_if_no_live
def test_live_fox_cfb_teams() -> None:
    df = cw.fox_cfb_teams()
    assert isinstance(df, pl.DataFrame) and df.height > 100
    assert {"fox_team_id", "abbreviation", "name"}.issubset(df.columns)


@skip_if_no_live
def test_live_yahoo_cfb_teams() -> None:
    df = cw.yahoo_cfb_teams(season=2024)
    # Yahoo serves an empty payload to some CI runner IPs (observed on
    # macos-latest while ubuntu/windows passed in the same run, #229) --
    # runner-specific upstream blocking, not schema drift. Real drift still
    # fails below whenever data IS returned.
    if df.height == 0:
        pytest.skip("upstream returned empty payload (runner-specific Yahoo block, #229)")
    assert isinstance(df, pl.DataFrame) and df.height > 100
    assert {"team_id", "abbreviation", "full_name"}.issubset(df.columns)


@skip_if_no_live
def test_live_cfb_teams_crosswalk_matches_majority() -> None:
    yahoo = cw.yahoo_cfb_teams(season=2024)
    if yahoo.height == 0:
        pytest.skip("upstream returned empty payload (runner-specific Yahoo block, #229)")
    df = cfb_teams_crosswalk(season=2024)
    assert df.height > 100
    # the big-brand teams should hit all three providers
    full = df.filter(pl.col("matched_sources") == "espn+fox+yahoo")
    assert full.height > 80, f"only {full.height} fully-matched teams"
    # Since sdv-py #1250 (Yahoo's shangrila API) Yahoo carries every division, and the crosswalk
    # keeps them all: most D2/D3/NAIA/USCAA teams have no ESPN entry, so the rate is scoped to
    # FBS + FCS. There ESPN's directory is near-exhaustive, so (with the alias table) essentially
    # every Yahoo team resolves to an ESPN id. Observed 2026-11-24: 265/266 (only UT Rio Grande
    # Valley, absent from ESPN's directory); all divisions 478/540. The margin allows future Yahoo
    # additions that predate an alias entry.
    # Start from Yahoo's own FBS + FCS ids, so an id the crosswalk drops counts as unmatched.
    top = yahoo.filter(pl.col("division").is_in(["FBS", "FCS"])).select(pl.col("team_id").alias("yahoo_team_id"))
    assert top.height > 250, top.height
    assert df.schema["yahoo_team_id"] == top.schema["yahoo_team_id"]
    # one row per FBS/FCS id (below that, ESPN lists some schools twice, e.g. two Roosevelt Lakers ids)
    ids = df.filter(pl.col("yahoo_team_id").is_in(top["yahoo_team_id"].implode())).select(
        "yahoo_team_id", "espn_team_id"
    )
    yahoo = top.join(ids, on="yahoo_team_id", how="left", validate="1:1")
    matched = yahoo.filter(pl.col("espn_team_id").is_not_null())
    rate = matched.height / yahoo.height
    assert rate >= 0.97, f"Yahoo->ESPN match rate {rate:.3f} ({matched.height}/{yahoo.height})"


@skip_if_no_live
def test_live_fox_cfb_schedule_regular_week() -> None:
    df = cw.fox_cfb_schedule(segment_id="2025-5-1")  # regular-season week 5
    assert isinstance(df, pl.DataFrame) and df.height > 0
    assert {"game_id", "date", "home_team", "away_team", "segment_id"}.issubset(df.columns)
    # the "-1" suffix must yield real September dates, not relabeled postseason
    assert all(d.startswith("2025-09") for d in df["date"].str.slice(0, 7).to_list())


@skip_if_no_live
def test_live_fox_cfb_schedule_full_season() -> None:
    df = cw.fox_cfb_schedule(2025)  # full season: regular + conf champs + bowls + CFP
    assert df.height > 700, f"expected a full season, got {df.height}"
    assert df["game_id"].n_unique() == df.height, "game_ids must be deduped across segments"
    dates = df["date"].str.slice(0, 10)
    assert dates.min() < "2025-09-15"  # opens in (Aug) regular season
    assert dates.max() > "2026-01-01"  # runs through the bowls/CFP


@skip_if_no_live
def test_live_cfb_schedule_crosswalk_week() -> None:
    df = cfb_schedule_crosswalk(2025, 5)
    assert df.height > 0
    assert "fox_game_id" in df.columns
    # With the "-1" regular-season fix, Fox now resolves the week, so the three
    # providers should agree on most games.
    fox_matched = df.filter(pl.col("fox_game_id").is_not_null())
    assert fox_matched.height > 0, "Fox should match regular-season games"


@skip_if_no_live
def test_live_cfb_schedule_crosswalk_full_season() -> None:
    df = cfb_schedule_crosswalk(2025)  # whole season: regular + bowls + CFP
    espn = df.filter(pl.col("espn_game_id").is_not_null())
    assert espn.height > 800, f"expected a full ESPN season, got {espn.height}"
    # date span proves regular season + postseason are both present
    dates = df["espn_date"].drop_nulls().str.slice(0, 10)
    assert dates.min() < "2025-09-15" and dates.max() > "2026-01-01"
    # postseason bowls should match all three providers (ESPN's resolved bracket
    # + Fox bowls segment + Yahoo postseason weeks)
    jan = espn.filter(pl.col("espn_date").str.slice(0, 7) >= "2025-12")
    assert jan.filter(pl.col("matched_sources") == "espn+fox+yahoo").height > 10


def test_schedule_crosswalk_espn_leg_uses_plain_http_site_api(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every ESPN request the schedule crosswalk makes (calendar + weekly
    scoreboards) goes to ``https://site.api.espn.com`` -- the host the rest of
    sdv-py uses -- not the https host, which 403s from some datacenter egress.
    The calendar body is the real 2024 capture; scoreboards return no events."""
    import json
    from pathlib import Path

    import sportsdataverse.cfb.cfb_schedule as sched

    calendar = json.loads(
        (Path(__file__).resolve().parents[1] / "fixtures" / "cfb_schedule" / "cfb_calendar_2024.json").read_text(
            encoding="utf-8"
        )
    )
    urls: list[str] = []

    class _Resp:
        def __init__(self, body: dict[str, Any]) -> None:
            self._body = body

        def json(self) -> dict[str, Any]:
            return self._body

    def fake_download(url: str, params: Any = None, **kwargs: Any) -> _Resp:
        urls.append(url)
        return _Resp(calendar if params and "week" not in params else {"events": []})

    monkeypatch.setattr(sched, "download", fake_download)
    cfb_schedule_crosswalk(2024, providers=("espn",))
    cfb_schedule_crosswalk(2024, 5, providers=("espn",))
    assert len(urls) == 20  # calendar + 16 regular weeks + bowls + CFP, then the week-5 slate
    prefix = "https://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard"
    assert all(u == prefix for u in urls), sorted(set(urls))


# ---------------------------------------------------------------------------
# Determinism: a truncated Yahoo body (regression, 2026-10-12)
# ---------------------------------------------------------------------------
class _Resp:
    def __init__(self, text: str) -> None:
        self.text, self.status_code = text, 200

    def json(self) -> Any:
        return json.loads(self.text)


def _yahoo_week_body(week: int) -> str:
    """The committed real leagueGameIdsByDate capture, its game ids made unique per week."""
    raw = load_fixture("yahoo", "shangrila_league_game_ids_by_date_ncaaf_2025_w5")
    for g in raw["data"]["leagues"][0]["games"]:
        g["gameId"] = f"{g['gameId']}.w{week}"
    return json.dumps(raw)


def _yahoo_games_body(game_ids: str) -> str:
    """The committed real scoreboardGame capture, answering the requested (suffixed) ids."""
    raw = load_fixture("yahoo", "shangrila_scoreboard_game_ncaaf_2025_w5")
    by_id = {g["gameId"]: g for g in raw["data"]["games"]}
    games = []
    for gid in game_ids.split(","):
        game = dict(by_id[gid.rsplit(".w", 1)[0]])
        game["gameId"] = gid
        games.append(game)
    return json.dumps({"data": {"games": games}})


def _yahoo_transport(monkeypatch: pytest.MonkeyPatch, cut: Any) -> Counter:
    """Serve every Yahoo week; ``cut(week, n)`` truncates the n-th id-list fetch of a week mid-body."""
    import sportsdataverse._codegen_runtime as rt

    calls: Counter = Counter()

    def download(url: str, params: dict[str, Any], **k: Any) -> _Resp:
        if url.endswith("/scoreboardGame"):
            return _Resp(_yahoo_games_body(params["gameId"]))
        week = params["week"]
        calls[week] += 1
        body = _yahoo_week_body(week)
        return _Resp(body[: len(body) // 2] if cut(week, calls[week]) else body)

    monkeypatch.setattr(rt, "download", download)
    monkeypatch.setattr(rt, "_TRUNCATED_JSON_DELAY", 0)
    return calls


def test_schedule_crosswalk_is_stable_across_a_truncated_yahoo_body(monkeypatch: pytest.MonkeyPatch) -> None:
    # Yahoo answered HTTP 200 with a cut-off JSON body for weeks 5 and 12 in one of
    # three builds. The week was skipped, so its Yahoo-only rows vanished (1,565 vs
    # 1,608 rows) and its ESPN rows lost their Yahoo id. It is re-fetched now.
    _yahoo_transport(monkeypatch, lambda week, n: False)
    clean = cfb_schedule_crosswalk(2026, providers=("yahoo",))
    calls = _yahoo_transport(monkeypatch, lambda week, n: week in (5, 12) and n == 1)
    flaky = cfb_schedule_crosswalk(2026, providers=("yahoo",))
    assert flaky.height == clean.height > 0
    assert flaky.equals(clean)
    assert calls[5] == calls[12] == 2 and calls[6] == 1


def test_schedule_crosswalk_fails_when_a_yahoo_week_stays_truncated(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError

    calls = _yahoo_transport(monkeypatch, lambda week, n: week == 5)
    with pytest.raises(CrosswalkSourceError, match=r"week=5.*non-JSON body"):
        cfb_schedule_crosswalk(2026, providers=("yahoo",))
    assert calls[5] == 3  # one fetch + two re-fetches, then the build fails


def test_alabama_roster_keeps_unmatched_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cw, "_get", lambda *a, **k: load_fixture("espn", "team_roster_cfb"))
    monkeypatch.setattr(cw, "yahoo_team_roster", lambda **k: load_fixture("yahoo", "shangrila_team_roster_ncaaf"))
    espn = cw._espn_roster(333)
    yahoo = cw._yahoo_roster("ncaaf.t.333")
    expected = {
        5141394: "ncaaf.p.470421",
        4888707: "ncaaf.p.337785",
        5110500: "ncaaf.p.455512",
        4692044: "ncaaf.p.316903",
        4685507: "ncaaf.p.333303",
    }
    for players in (yahoo, list(reversed(yahoo))):
        rows = _merge_rosters(espn, [], players)
        assert len(rows) == 101
        assert [r["espn_athlete_id"] for r in rows[:-1]] == [e["athlete_id"] for e in espn]
        assert rows[-1]["yahoo_athlete_id"] == "ncaaf.p.312695"
        assert [r["yahoo_athlete_id"] for r in rows[:-1]] == [expected.get(e["athlete_id"]) for e in espn]
    # A missing anchor and a missing Yahoo player must not shift the next match.
    rows = _merge_rosters([{}, *espn], [], [y for y in yahoo if y["athlete_id"] != expected[5110500]])
    assert rows[0]["yahoo_athlete_id"] is None
    assert rows[41]["yahoo_athlete_id"] is None
    assert rows[86]["yahoo_athlete_id"] == expected[4685507]
