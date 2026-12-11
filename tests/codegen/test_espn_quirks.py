"""ESPN quirks verified live on 2026-11-17 and how the generated wrappers now handle them."""

import inspect

import pytest

from sportsdataverse._codegen_runtime import _check_status
from sportsdataverse.errors import NoDataError

_CORE = "https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/events/1/competitions/1/probabilities"
_NOT_SUPPORTED = (
    '{"error":{"message":"Probabilities are not supported for sport: hockey, league: nhl, '
    'competition: 401802532","code":400}}'
)


def test_espn_not_supported_400_is_no_data():
    with pytest.raises(NoDataError, match="not supported"):
        _check_status(_CORE, 400, _NOT_SUPPORTED)


def test_other_400s_stay_value_errors():
    # A range on a league scoreboard is a bad request, not an absent resource.
    with pytest.raises(ValueError, match="HTTP 400"):
        _check_status(
            "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard",
            400,
            '{"code":400,"message":"Failed to get events endpoint."}',
        )
    # "not supported" from a host that is not ESPN keeps the repo-wide 400 rule.
    with pytest.raises(ValueError):
        _check_status("https://api.example.com/x", 400, "not supported")


def test_espn_query_param_not_supported_is_a_bad_request():
    # Core v2 /athletes?active=true for the CFL, verbatim (2026-12-05): a parameter the sport does
    # not take, so the request is wrong. It must not read as "no data" (#1526).
    url = "https://sports.core.api.espn.com/v2/sports/football/leagues/cfl/athletes"
    body = '{"error":{"message":"\'active\' query param not supported for sport/league","code":400}}'
    with pytest.raises(ValueError, match="query param not supported") as info:
        _check_status(url, 400, body)
    assert not isinstance(info.value, NoDataError)


@pytest.mark.parametrize(
    ("module", "prefix", "default"),
    [
        ("sportsdataverse.nba.nba_espn_ext", "nba", True),
        ("sportsdataverse.nfl.nfl_espn_ext", "nfl", True),
        ("sportsdataverse.wnba.wnba_espn_ext", "wnba", None),
        ("sportsdataverse.football.cfl.cfl_espn_ext", "cfl", None),
        ("sportsdataverse.soccer.mls.mls_espn_ext", "mls", None),
        ("sportsdataverse.soccer.soccer_espn_ext", "soccer", None),
    ],
)
def test_players_index_sends_active_only_where_core_v2_takes_it(module, prefix, default):
    import importlib

    fn = getattr(importlib.import_module(module), f"espn_{prefix}_players_index")
    assert inspect.signature(fn).parameters["active"].default is default


@pytest.mark.parametrize("prefix", ["mbb", "wbb"])
def test_college_basketball_scoreboard_defaults_to_division_one(prefix):
    import importlib

    mod = importlib.import_module(f"sportsdataverse.{prefix}.{prefix}_espn_ext")
    fn = getattr(mod, f"espn_{prefix}_scoreboard")
    assert inspect.signature(fn).parameters["groups"].default == 50


def test_pro_scoreboard_keeps_no_group_default():
    from sportsdataverse.nba.nba_espn_ext import espn_nba_scoreboard

    assert inspect.signature(espn_nba_scoreboard).parameters["groups"].default is None


def test_empty_team_route_warns_and_names_its_replacement(monkeypatch):
    from sportsdataverse.nba import nba_espn_ext as mod

    monkeypatch.setattr(mod, "_get", lambda url, params=None, **kw: {})
    with pytest.warns(DeprecationWarning, match=r"espn_nba_team_injuries is deprecated.*use espn_nba_injuries"):
        mod.espn_nba_team_injuries(team_id=13, return_parsed=False)
    with pytest.warns(
        DeprecationWarning, match=r"espn_nba_team_history is deprecated and will be removed in 0\.4\.0\."
    ):
        mod.espn_nba_team_history(team_id=13, return_parsed=False)


def test_athlete_news_warns_and_names_the_overview(monkeypatch):
    """#1520: Site v2 athletes/{id}/news answered no news of the athlete in every league probed."""
    from sportsdataverse.nba import nba_espn_ext as mod

    monkeypatch.setattr(mod, "_get", lambda url, params=None, **kw: {"header": "{0} News", "articles": []})
    with pytest.warns(DeprecationWarning, match=r"espn_nba_player_news is deprecated.*use espn_nba_player_overview"):
        mod.espn_nba_player_news(athlete_id=1966, return_parsed=False)


def test_league_news_takes_a_team_filter(monkeypatch):
    """The team_news deprecation sends users to the league feed's ``team`` argument; it must reach the query."""
    from sportsdataverse.nba import nba_espn_ext as mod

    seen = {}

    def fake_get(url, params=None, **kw):
        seen.update(params or {})
        return {"articles": []}

    monkeypatch.setattr(mod, "_get", fake_get)
    assert inspect.signature(mod.espn_nba_news).parameters["team"].default is None
    mod.espn_nba_news(team=13, return_parsed=False)
    assert str(seen["team"]) == "13"
    seen.clear()
    mod.espn_nba_news(return_parsed=False)
    assert seen.get("team") is None  # a None param is dropped from the query string
