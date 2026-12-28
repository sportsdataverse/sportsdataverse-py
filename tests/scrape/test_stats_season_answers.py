"""A stats answer for another season is never filed under the season that was asked for.

Real captures: ``tests/fixtures/stats_season_answers/`` (provenance in its README).
"""

from __future__ import annotations

import inspect
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from sportsdataverse.nba import nba_stats
from sportsdataverse.scrape.stats import league_config, refill
from sportsdataverse.scrape.stats import season_capture as sc
from sportsdataverse.scrape.stats.endpoints import answers_other_season, discover, season_variants
from sportsdataverse.wnba import wnba_stats

_FIXTURES = Path(__file__).parents[1] / "fixtures"


def _capture(name: str) -> dict:
    """One real capture by file name."""
    return json.loads((_FIXTURES / "stats_season_answers" / f"{name}.json").read_text(encoding="utf-8"))


@pytest.fixture(autouse=True)
def _no_retry_pause(monkeypatch):
    """The empty-refresh retries wait between attempts; the tests do not."""
    monkeypatch.setattr(sc, "_EMPTY_REFRESH_PAUSE_S", 0)


def _one_call(monkeypatch, endpoint: str, variant: str | None, kwargs: dict) -> None:
    """Plan exactly one season-level call."""
    monkeypatch.setattr(sc, "plan_season", lambda *_a: iter([(endpoint, variant, kwargs)]))


def _sweep(root, season: int, answers: list, *, refresh: bool = False, league: str = "00"):
    """One capture_season pass whose fetches return ``answers`` in order.

    Returns the (written, skipped, failed) counts, how many calls were made and the log.
    """
    left, messages = list(answers), []
    counts = sc.capture_season(
        season,
        root,
        lambda _endpoint, _kwargs: left.pop(0),
        SimpleNamespace(),
        "nba_stats" if league == "00" else "wnba_stats",
        league,
        log=messages.append,
        refresh=refresh,
    )
    return counts, len(answers) - len(left), messages


# -- what is asked for ---------------------------------------------------------


def test_leagueleaders_sweeps_modes_within_each_season_type() -> None:
    calls = season_variants(nba_stats.nba_stats_leagueleaders, 2019, "00")
    assert [(slug, kw["season"], kw["season_type_all_star"], kw["per_mode48"]) for slug, kw in calls] == [
        ("regular-season_totals", "2019-20", "Regular Season", "Totals"),
        ("regular-season_pergame", "2019-20", "Regular Season", "PerGame"),
        ("playoffs_totals", "2019-20", "Playoffs", "Totals"),
        ("playoffs_pergame", "2019-20", "Playoffs", "PerGame"),
    ]


def test_playoffpicture_is_asked_for_its_own_season() -> None:
    """Without ``season_id`` every store year kept the wrapper's default, 2022-23."""
    calls = list(season_variants(nba_stats.nba_stats_playoffpicture, 2004, "00"))
    assert [(variant, kwargs["season_id"]) for variant, kwargs in calls] == [(None, "22004")]


@pytest.mark.parametrize(
    ("module", "prefix", "league_id"), [(nba_stats, "nba_stats", "00"), (wnba_stats, "wnba_stats", "10")]
)
def test_every_season_endpoint_that_takes_a_season_is_sent_one(module, prefix, league_id) -> None:
    """A season parameter spelled in a way the sweep does not know is a call for no season."""
    unsent = []
    for endpoint in discover(module, prefix)[1]:
        fn = getattr(module, f"{prefix}_{endpoint}")
        seasons = [
            p
            for p in inspect.signature(fn).parameters
            if p.startswith("season") and not p.startswith(("season_type", "season_segment"))
        ]
        sent = next(season_variants(fn, 2023, league_id))[1]
        if seasons and not any("2023" in str(sent.get(p)) for p in seasons):
            unsent.append((endpoint, seasons))
    assert unsent == []


# -- what an answer says it is for ---------------------------------------------


@pytest.mark.parametrize(
    ("name", "kwargs", "other"),
    [
        ("nba_assisttracker_2024_unread", {"season_nullable": "2023-24"}, True),
        ("nba_assisttracker_2026", {"season_nullable": "2025-26"}, False),
        ("nba_assisttracker_2026", {"season_nullable": "2024-25"}, True),
        ("nba_leaguegamefinder_2027_regular", {"season_nullable": "2026-27"}, False),
        ("nba_leaguegamefinder_2027_regular", {"season_nullable": "2026"}, False),  # bare START year
        ("nba_playoffpicture_2005_unread", {"season_id": "22004"}, True),
        ("nba_playoffpicture_2005_unread", {"season_id": "22022"}, False),
        ("wnba_leaguegamefinder_2015_playoffs_unread", {"season_nullable": "2015"}, True),
        ("wnba_leaguegamefinder_2026_playoffs", {"season_nullable": "2026"}, False),
        # says nothing about its season, and a call that asked for none: accepted
        ("nba_leaguedashoppptshot_2020", {"season": "2019-20"}, False),
        ("nba_assisttracker_2024_unread", {"league_id": "00"}, False),
    ],
)
def test_the_echoed_season_is_compared_with_the_one_sent(name, kwargs, other) -> None:
    """Null and other years are another season; a span and its start year are the same."""
    assert answers_other_season(_capture(name), kwargs) is other


@pytest.mark.parametrize("payload", [None, {}, [], {"parameters": None}, {"meta": {"version": 1}, "games": []}])
def test_a_payload_without_echoed_parameters_is_accepted(payload) -> None:
    """The v3 envelopes echo nothing, and an empty payload has its own guard."""
    assert answers_other_season(payload, {"season": "2023-24"}) is False


# -- resume --------------------------------------------------------------------


def test_resume_replaces_a_capture_of_another_season_and_keeps_the_right_one(tmp_path, monkeypatch) -> None:
    """The all-time assist count was on disk under 2025-26, so no sweep asked again."""
    _one_call(monkeypatch, "assisttracker", "regular-season_totals", {"season_nullable": "2025-26"})
    path = sc.payload_path(tmp_path, "assisttracker", 2026, "regular-season_totals")
    sc.write_payload(path, _capture("nba_assisttracker_2024_unread"))
    right = _capture("nba_assisttracker_2026")

    assert _sweep(tmp_path, 2025, [right])[:2] == ((1, 0, 0), 1)
    assert json.loads(path.read_text()) == right
    assert _sweep(tmp_path, 2025, [right])[:2] == ((0, 1, 0), 0)  # now it is present


def test_an_answer_for_another_season_is_never_written(tmp_path, monkeypatch) -> None:
    """It is a failed call: no new file, and a capture already there stays as it is."""
    _one_call(monkeypatch, "leaguegamefinder", "playoffs", {"season_nullable": "2015"})
    unread = _capture("wnba_leaguegamefinder_2015_playoffs_unread")
    path = sc.payload_path(tmp_path, "leaguegamefinder", 2015, "playoffs")
    counts, _calls, messages = _sweep(tmp_path, 2015, [unread], league="10")
    assert counts == (0, 0, 1)
    assert not path.exists()
    assert any("another season, not persisted" in m for m in messages)

    _one_call(monkeypatch, "leaguegamefinder", "playoffs", {"season_nullable": "2026"})
    path = sc.payload_path(tmp_path, "leaguegamefinder", 2026, "playoffs")
    right = _capture("wnba_leaguegamefinder_2026_playoffs")
    sc.write_payload(path, right)
    assert _sweep(tmp_path, 2026, [unread], refresh=True, league="10")[0] == (0, 0, 1)
    assert json.loads(path.read_text()) == right


def test_resume_leaves_the_rosters_filed_under_start_years(tmp_path) -> None:
    """hoopR-nba-stats-raw's 1996 to 2025 rosters name the year after the one a resume asks for."""
    roster = json.loads((_FIXTURES / "nba_stats" / "commonteamroster_1610612747_2023_24.json").read_text())
    path = sc.payload_path(tmp_path, "commonteamroster", 2023, "1610612747")
    sc.write_payload(path, roster)
    teams = {"resultSets": [{"name": "t", "headers": ["TEAM_ID"], "rowSet": [[1610612747]]}]}
    sc.write_payload(sc.payload_path(tmp_path, "leaguedashteamstats", 2023, "regular-season_base_totals"), teams)

    def nba_stats_leaguedashteamstats(season="", season_type_="", measure_type_="", per_mode_="", league_id=""):
        """Signature of the call whose rows list the season's teams."""

    module = SimpleNamespace(
        nba_stats_leaguedashteamstats=nba_stats_leaguedashteamstats,
        nba_stats_commonteamroster=lambda season="", team_id="", league_id="": None,
    )
    asked = []

    def fetch(endpoint, _kwargs):
        """Only the other team-stats variants, which are not on disk, may be asked for."""
        asked.append(endpoint)
        raise RuntimeError("offline")

    sc.capture_season(2022, tmp_path, fetch, module, "nba_stats", "00")
    assert "leaguedashteamstats" in asked and "commonteamroster" not in asked
    assert json.loads(path.read_text()) == roster


# -- refresh -------------------------------------------------------------------


def test_refresh_lets_no_rows_replace_another_seasons_rows(tmp_path, monkeypatch) -> None:
    """2026-27 playoffs: the 2026 Finals on disk held off every correct empty answer."""
    _one_call(monkeypatch, "leaguegamefinder", "playoffs", {"season_nullable": "2026-27"})
    path = sc.payload_path(tmp_path, "leaguegamefinder", 2027, "playoffs")
    sc.write_payload(path, _capture("nba_leaguegamefinder_2027_playoffs_unread"))
    empty = _capture("nba_leaguegamelog_2027_playoffs_empty")
    assert _sweep(tmp_path, 2026, [empty], refresh=True)[:2] == ((1, 0, 0), 1)
    assert json.loads(path.read_text()) == empty


def test_a_retry_that_answers_another_season_does_not_count(tmp_path, monkeypatch) -> None:
    """Rows for no season must not end the retries of an empty refresh."""
    _one_call(monkeypatch, "leaguegamefinder", "regular-season", {"season_nullable": "2026-27"})
    path = sc.payload_path(tmp_path, "leaguegamefinder", 2027, "regular-season")
    right = _capture("nba_leaguegamefinder_2027_regular")
    sc.write_payload(path, right)
    empty, unread = (
        _capture("nba_leaguegamelog_2027_playoffs_empty"),
        _capture("nba_leaguegamefinder_2027_playoffs_unread"),
    )
    assert _sweep(tmp_path, 2026, [empty, unread, unread], refresh=True)[:2] == ((0, 1, 0), 3)
    assert json.loads(path.read_text()) == right


# -- refill --------------------------------------------------------------------


def test_refill_does_not_fill_a_gap_with_another_season(tmp_path, monkeypatch) -> None:
    """The empty file stays, so the next refill asks again."""
    target = sc.payload_path(tmp_path, "playoffpicture", 2005)
    target.parent.mkdir(parents=True)
    target.write_text("{}")
    monkeypatch.setattr(refill, "load_proxies", lambda: [])
    monkeypatch.setattr(refill, "plan_season", lambda *_a: iter([("playoffpicture", None, {"season_id": "22004"})]))
    stats = SimpleNamespace(nba_stats_playoffpicture=lambda **_k: _capture("nba_playoffpicture_2005_unread"))
    monkeypatch.setattr(refill.importlib, "import_module", lambda _name: stats)
    assert refill.main(league_config.NBA, ["--allow-direct"], default_root=tmp_path) == 0
    assert target.read_text() == "{}"
