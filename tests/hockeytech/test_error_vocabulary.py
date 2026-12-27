"""Every HockeyTech caller keeps the error vocabulary (PY-4).

``hockeytech_api`` raises ``AssetFetchError`` for a failed fetch and
``NoDataError`` for a 404 (pinned in ``test_client.py``). These tests check that
no caller turns either back into an empty frame: the 13 family callables in all
20 leagues, the PWHL surface, the season helpers, and the analytics. The one
graceful empty (MJHL's access-denied ``gc`` reply) is driven end to end.
"""

from __future__ import annotations

from types import SimpleNamespace

import importlib
import pathlib

import pytest
import requests

from sportsdataverse.errors import AssetFetchError, NoDataError
from tests.conftest import load_fixture

LEAGUES = [
    "ahl", "ohl", "whl", "qmjhl", "echl", "sphl", "chl", "ushl", "bchl", "ajhl",
    "sjhl", "ojhl", "cchl", "gojhl", "mhl", "nojhl", "vijhl", "kijhl", "mjhl",
]  # fmt: skip

# (stem, args): every callable build_family() mints, called with no season so the
# season lookup goes through the family's own (patched) hockeytech_api.
FAMILY_CALLS = [
    ("season_id", ()),
    ("schedule", ()),
    ("pbp", (1,)),
    ("standings", ()),
    ("teams", ()),
    ("team_roster", (1,)),
    ("player_stats", (1,)),
    ("leaders", ()),
    ("game_summary", (1,)),
    ("game_shifts", (1,)),
    ("player_toi", (1,)),
    ("game_corsi", (1,)),
]

PWHL_CALLS = [
    ("pwhl_api", "pwhl_season_id", ()),
    ("pwhl_api", "most_recent_pwhl_season", ()),
    ("pwhl_api", "pwhl_schedule", ()),
    ("pwhl_api", "pwhl_scorebar", ()),
    ("pwhl_api", "pwhl_pbp", (1,)),
    ("pwhl_api", "pwhl_standings", ()),
    ("pwhl_api", "pwhl_teams", ()),
    ("pwhl_api", "pwhl_team_roster", (1,)),
    ("pwhl_api", "pwhl_player_stats", (1,)),
    ("pwhl_api", "pwhl_leaders", ()),
    ("pwhl_api", "pwhl_game_summary", (1,)),
    ("pwhl_api", "pwhl_game_info", (1,)),
    ("pwhl_api", "pwhl_player_box", (1,)),
    ("pwhl_api", "pwhl_player_info", (1,)),
    ("pwhl_api", "pwhl_player_game_log", (1,)),
    ("pwhl_api", "pwhl_player_search", ("poulin",)),
    ("pwhl_api", "pwhl_stats", ()),
    ("pwhl_api", "pwhl_transactions", ()),
    ("pwhl_api", "pwhl_playoff_bracket", ()),
    ("pwhl_analytics", "pwhl_game_shifts", (1,)),
    ("pwhl_analytics", "pwhl_player_toi", (1,)),
    ("pwhl_analytics", "pwhl_game_corsi", (1,)),
]

_FIX = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "hockeytech"


def _raiser(exc):
    def fake(*_a, **_k):
        raise exc

    return fake


def _patch_all(monkeypatch, fake):
    """Point every module-level ``hockeytech_api`` reference at ``fake``."""
    from sportsdataverse.hockeytech import _client, _family
    from sportsdataverse.pwhl import pwhl_analytics, pwhl_api

    for mod in (_client, _family, pwhl_api, pwhl_analytics):
        monkeypatch.setattr(mod, "hockeytech_api", fake)


# ---------------------------------------------------------------------------
# A failed fetch reaches the caller of every public function.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("exc", [AssetFetchError("HTTP 503"), NoDataError("HTTP 404")])
@pytest.mark.parametrize("stem, args", FAMILY_CALLS)
@pytest.mark.parametrize("lg", LEAGUES)
def test_family_callable_propagates_fetch_errors(monkeypatch, lg, stem, args, exc):
    _patch_all(monkeypatch, _raiser(exc))
    fn = getattr(importlib.import_module(f"sportsdataverse.hockey.{lg}"), f"{lg}_{stem}")
    with pytest.raises(type(exc)):
        fn(*args)


@pytest.mark.parametrize("lg", LEAGUES)
def test_family_most_recent_propagates_fetch_errors(monkeypatch, lg):
    _patch_all(monkeypatch, _raiser(AssetFetchError("HTTP 503")))
    with pytest.raises(AssetFetchError):
        getattr(importlib.import_module(f"sportsdataverse.hockey.{lg}"), f"most_recent_{lg}_season")()


@pytest.mark.parametrize("exc", [AssetFetchError("HTTP 503"), NoDataError("HTTP 404")])
@pytest.mark.parametrize("module, name, args", PWHL_CALLS)
def test_pwhl_callable_propagates_fetch_errors(monkeypatch, module, name, args, exc):
    _patch_all(monkeypatch, _raiser(exc))
    fn = getattr(importlib.import_module(f"sportsdataverse.pwhl.{module}"), name)
    with pytest.raises(type(exc)):
        fn(*args)


def test_enrich_pbp_fetch_errors_propagate(monkeypatch):
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import enrich_pbp

    _patch_all(monkeypatch, _raiser(AssetFetchError("HTTP 503")))
    df = P.parse_pbp(load_fixture("hockeytech", "pwhl_pbp_42"), pbp_style="hockeytech_a", game_id=42)
    with pytest.raises(AssetFetchError):
        enrich_pbp(df, "pwhl", 42)  # meta fetched live
    meta = load_fixture("hockeytech", "pwhl_game_summary_42")
    with pytest.raises(AssetFetchError):
        enrich_pbp(df, "pwhl", 42, meta_payload=meta)  # shifts fetched live


@pytest.mark.parametrize("pandas", [False, True])
def test_pwhl_streaks_makes_no_request(monkeypatch, pandas):
    """The view does not exist; the deprecated wrapper returns empty without asking."""
    import pandas as pd
    import polars as pl

    from sportsdataverse.pwhl import pwhl_api

    _patch_all(monkeypatch, _raiser(AssertionError("no request expected")))
    with pytest.warns(DeprecationWarning):
        frame = pwhl_api.pwhl_streaks(return_as_pandas=pandas)
    assert isinstance(frame, pd.DataFrame if pandas else pl.DataFrame)
    assert frame.shape == (0, 0)


# ---------------------------------------------------------------------------
# Season helpers.
# ---------------------------------------------------------------------------


def _seasons_fake(payload):
    return lambda league, feed, view, *a, **k: payload if view == "seasons" else {}


@pytest.mark.parametrize("lg, expected", [("pwhl", 2026), ("ahl", 2027), ("mjhl", 2027)])
def test_most_recent_season_is_the_newest_regular_season(monkeypatch, lg, expected):
    """AHL and MJHL list a 2026-27 regular season, so the old hard-coded 2026 was stale. The
    June PWHL capture ends at the "2026-27 Pre-Season" (id 10): its newest regular season is
    still 2025-26."""
    _patch_all(monkeypatch, _seasons_fake(load_fixture("hockeytech", f"{lg}_seasons")))
    mod = importlib.import_module("sportsdataverse.pwhl.pwhl_api" if lg == "pwhl" else f"sportsdataverse.hockey.{lg}")
    assert getattr(mod, f"most_recent_{lg}_season")() == expected


@pytest.mark.parametrize("lg", ["pwhl", "ahl"])
def test_most_recent_season_answered_empty_is_no_data(monkeypatch, lg):
    _patch_all(monkeypatch, _seasons_fake({"SiteKit": {"Seasons": []}}))
    mod = importlib.import_module("sportsdataverse.pwhl.pwhl_api" if lg == "pwhl" else f"sportsdataverse.hockey.{lg}")
    with pytest.raises(NoDataError, match="lists no season"):
        getattr(mod, f"most_recent_{lg}_season")()


def test_resolve_season_id_reads_the_live_list(monkeypatch):
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    _patch_all(monkeypatch, _seasons_fake(load_fixture("hockeytech", "pwhl_seasons")))
    assert resolve_season_id("ahl", season=2026) == 8
    assert resolve_season_id("ahl", season=2026, game_type="playoffs") == 9


@pytest.mark.parametrize("exc", [AssetFetchError("HTTP 503"), NoDataError("HTTP 404")])
def test_resolve_season_id_non_pwhl_reraises(monkeypatch, exc):
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    _patch_all(monkeypatch, _raiser(exc))
    with pytest.raises(type(exc)):
        resolve_season_id("echl", season=2025)


def test_resolve_season_id_pwhl_falls_back_on_failed_fetch(monkeypatch):
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    _patch_all(monkeypatch, _raiser(AssetFetchError("HTTP 503")))
    # The stale table answers only with a warning that names the failure.
    with pytest.warns(UserWarning, match=r"seasons feed failed \(AssetFetchError: HTTP 503\).*bundled table"):
        assert resolve_season_id("pwhl", season=2025) == 5
    # A season the table lacks re-raises the failed fetch; it used to be a "bad request" ValueError.
    with pytest.raises(AssetFetchError, match="HTTP 503"):
        resolve_season_id("pwhl", season=2031)


@pytest.mark.parametrize("lg", ["pwhl", "ahl"])
def test_default_season_reads_the_seasons_feed_once(monkeypatch, lg):
    """A call with no season picks the newest regular season and resolves its id from ONE
    ``modulekit/seasons`` fetch; it used to fetch the feed a second time to resolve the year it had
    just read (B-L77). The June PWHL capture's newest regular season is 2025-26 (id 8)."""
    payload = load_fixture("hockeytech", f"{lg}_seasons")
    views: list = []

    def fake(league, feed, view, *a, **k):
        views.append(view)
        return payload if view == "seasons" else {}

    _patch_all(monkeypatch, fake)
    mod = importlib.import_module("sportsdataverse.pwhl.pwhl_api" if lg == "pwhl" else f"sportsdataverse.hockey.{lg}")
    getattr(mod, f"{lg}_schedule")()
    assert views.count("seasons") == 1
    assert views == ["seasons", "schedule"]


@pytest.mark.parametrize(
    "season, game_type, expected",
    [(2026, "regular", 90), (2026, "playoffs", 92), (2027, "regular", 94), (2025, "regular", 86)],
)
def test_resolve_season_id_skips_all_star_seasons(monkeypatch, season, game_type, expected):
    """The real AHL list puts "2026 All-Star Challenge" (91) ahead of "2025-26 Regular Season" (90)."""
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    _patch_all(monkeypatch, _seasons_fake(load_fixture("hockeytech", "ahl_seasons")))
    assert resolve_season_id("ahl", season=season, game_type=game_type) == expected


def test_resolve_season_id_keeps_a_preseason_exhibition(monkeypatch):
    """Names from the SJHL seasons capture (2026-07-12): an exhibition
    preseason is still a preseason; an all-star showcase is never the regular season."""
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    rows = [
        {"season_id": "67", "season_name": "2025 Western All Star Challenge"},
        {"season_id": "65", "season_name": "2025-26 Regular Season"},
        {"season_id": "66", "season_name": "2025-26 Preseason Exhibition"},
        {"season_id": "63", "season_name": "2024 Western All-Star Showcase"},
        {"season_id": "61", "season_name": "2024-25 Regular Season"},
    ]
    _patch_all(monkeypatch, _seasons_fake({"SiteKit": {"Seasons": rows}}))
    assert resolve_season_id("sjhl", season=2026, game_type="preseason") == 66
    assert resolve_season_id("sjhl", season=2025) == 61
    with pytest.raises(ValueError):
        resolve_season_id("sjhl", season=2024)  # only the showcase carries 2024


def test_pwhl_fallback_table_matches_the_real_seasons_list():
    """Every id in the committed PWHL seasons capture is in the fallback, with the same labels."""
    from sportsdataverse.hockeytech._leagues import _PWHL_SEASON_FALLBACK
    from sportsdataverse.hockeytech._parsers import parse_seasons

    live = parse_seasons(load_fixture("hockeytech", "pwhl_seasons"))
    table = {r["season_id"]: (r["season_yr"], r["game_type_label"]) for r in _PWHL_SEASON_FALLBACK}
    for sid, yr, label in live.select("season_id", "season_yr", "game_type_label").iter_rows():
        assert table.get(sid) == (yr, label), sid
    assert table[11] == (2027, "regular")  # live 2026-10-05: "2026-27 Regular Season"


@pytest.mark.parametrize(
    "season, game_type, expected",
    [(2026, "playoffs", 9), (2027, "regular", 11), (2027, "preseason", 10), (2024, "preseason", 2)],
)
def test_pwhl_fallback_covers_current_seasons(monkeypatch, season, game_type, expected):
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    _patch_all(monkeypatch, _raiser(AssetFetchError("HTTP 503")))
    with pytest.warns(UserWarning, match="bundled table"):
        assert resolve_season_id("pwhl", season=season, game_type=game_type) == expected


def test_resolve_season_id_pwhl_falls_back_when_list_lacks_season(monkeypatch):
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    seasons = load_fixture("hockeytech", "pwhl_seasons")
    seasons["SiteKit"]["Seasons"] = [s for s in seasons["SiteKit"]["Seasons"] if s["season_id"] != "1"]
    _patch_all(monkeypatch, _seasons_fake(seasons))
    assert resolve_season_id("pwhl", season=2024) == 1


def test_resolve_season_id_pwhl_does_not_swallow_programming_errors(monkeypatch):
    from sportsdataverse.hockeytech._leagues import resolve_season_id

    _patch_all(monkeypatch, _raiser(TypeError("bug")))
    with pytest.raises(TypeError):
        resolve_season_id("pwhl", season=2025)


# Every wrapper that defaults its season: (module, function, extra positional args).
SEASON_DEFAULTING = [("family", stem, args) for stem, args in (
    ("standings", ()), ("teams", ()), ("team_roster", (1,)), ("leaders", ()),
)] + [("pwhl_api", name, args) for name, args in (
    ("pwhl_standings", ()), ("pwhl_teams", ()), ("pwhl_team_roster", (1,)),
    ("pwhl_leaders", ()), ("pwhl_stats", ()), ("pwhl_playoff_bracket", ()),
)]  # fmt: skip


@pytest.mark.parametrize("seasons_reply", ["fails", "answered_empty"])
@pytest.mark.parametrize("module, name, args", SEASON_DEFAULTING)
def test_explicit_season_id_never_asks_for_seasons(monkeypatch, module, name, args, seasons_reply):
    """An explicit season_id is all the call needs; a dead seasons feed must not break it."""
    views = []

    def fake(league, feed, view, *a, **k):
        views.append(view)
        if view == "seasons":
            if seasons_reply == "fails":
                raise AssetFetchError("HTTP 503")
            return {"SiteKit": {"Seasons": []}}
        return {}

    _patch_all(monkeypatch, fake)
    if module == "family":
        fn = getattr(importlib.import_module("sportsdataverse.hockey.ahl"), f"ahl_{name}")
    else:
        fn = getattr(importlib.import_module(f"sportsdataverse.pwhl.{module}"), name)
    fn(*args, season_id=11)
    assert views and "seasons" not in views


def test_pwhl_playoff_bracket_defaults_to_newest_season_with_playoffs(monkeypatch):
    """The real list's newest season is 2026-27 (preseason only); the bracket is 2026's (9)."""
    from sportsdataverse.pwhl import pwhl_api

    sent = []

    def fake(league, feed, view, params=None, **k):
        if view == "seasons":
            return load_fixture("hockeytech", "pwhl_seasons")
        sent.append((view, dict(params or {})))
        return {}

    _patch_all(monkeypatch, fake)
    pwhl_api.pwhl_playoff_bracket()
    assert sent == [("brackets", {"season_id": 9, "league_id": 1})]


def test_pwhl_playoff_bracket_no_playoff_season_is_no_data(monkeypatch):
    seasons = load_fixture("hockeytech", "pwhl_seasons")
    seasons["SiteKit"]["Seasons"] = [s for s in seasons["SiteKit"]["Seasons"] if "Playoff" not in s["season_name"]]
    _patch_all(monkeypatch, _seasons_fake(seasons))
    from sportsdataverse.pwhl import pwhl_api

    with pytest.raises(NoDataError, match="no playoff season"):
        pwhl_api.pwhl_playoff_bracket()


# ---------------------------------------------------------------------------
# The documented graceful empty, end to end through the real client.
# ---------------------------------------------------------------------------


def _serve_by_view(monkeypatch, bodies):
    """Fake the HTTP session: answer with ``bodies[view-or-tab]`` (status 200)."""
    from urllib.parse import parse_qs, urlparse

    from sportsdataverse import dl_utils
    from sportsdataverse.hockeytech import _client

    def fake_get(url, **_k):
        q = parse_qs(urlparse(url).query)
        r = requests.Response()
        r.status_code = 200
        r._content = bodies[(q.get("view") or q.get("tab"))[0]]
        r.encoding = "utf-8"
        r.url = url
        return r

    monkeypatch.setattr(dl_utils, "_SHARED_SESSION", SimpleNamespace(get=fake_get))
    monkeypatch.setattr(_client.time, "sleep", lambda *_a, **_k: None)


def test_mjhl_game_summary_access_denied_is_empty_frames(monkeypatch):
    from sportsdataverse.hockey.mjhl import mjhl_game_summary

    _serve_by_view(monkeypatch, {"gamesummary": (_FIX / "mjhl_gamesummary_7301_access_denied.txt").read_bytes()})
    out = mjhl_game_summary(7301)
    assert all(out[k].height == 0 for k in ("goals", "penalties", "shots_by_period", "three_stars"))
    game = out["game"]  # the game_id stub row the parser always emits; no metadata
    assert game.height == 1 and game["game_id"][0] == 7301 and game["date"][0] is None


def test_mjhl_pbp_survives_access_denied_meta(monkeypatch):
    """PBP + shifts answer; only gamesummary is denied, and it is fetched once."""
    import json

    from sportsdataverse.hockeytech import _client
    from sportsdataverse.hockey.mjhl import mjhl_pbp

    real = _client.hockeytech_api
    seen = []

    def counting(*a, **k):
        seen.append(a[2])
        return real(*a, **k)

    _serve_by_view(
        monkeypatch,
        {
            "gameCenterPlayByPlay": ("(" + json.dumps(load_fixture("hockeytech", "ohl_pbp_27225")) + ")").encode(),
            "gamesummary": (_FIX / "mjhl_gamesummary_7301_access_denied.txt").read_bytes(),
            "gameshifts": json.dumps({"SiteKit": {"Gameshifts": {"home": [], "visitor": []}}}).encode(),
        },
    )
    from sportsdataverse.hockeytech import _family

    monkeypatch.setattr(_family, "hockeytech_api", counting)
    df = mjhl_pbp(7301)
    assert df.height > 0
    assert seen.count("gamesummary") == 1
