"""Core v2 ``teams_core``, ``standings_core`` and ``athlete_injuries``: what each wrapper requests and returns.

Recorded live 2026-12-03, one league per sport family (``tests/fixtures/espn/README.md``):

- ``/teams`` is a paginated index of ``$ref`` pointers, so the wrapper returns one row per team
  ``$ref`` plus the page envelope (``count``, ``page_count``).
- ``/standings`` answers a single ``$ref`` to the current season's standings, so the wrapper
  returns that one pointer.
- An athlete's injuries live under the season: ``/seasons/{season}/athletes/{id}/injuries``
  answers the injury objects, and the unseasoned ``/athletes/{id}/injuries`` answers 404.

These endpoints were wired to the Site v2 ``parse_teams`` / ``parse_standings`` / ``parse_injuries``,
which read none of those shapes: a lone ``team_$ref`` column, zero rows, and a ``NoDataError`` from
the 404.
Each case also checks the frame against the columns the generated docs promise.
"""

from __future__ import annotations

import importlib
import inspect
import json
from pathlib import Path

import pytest
import yaml

from tools.codegen import generate, spec

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "espn"
_SCHEMAS = generate.ROOT / "tools" / "codegen" / "schemas"
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_LEAGUES = {lg.prefix: lg for lg in _CFG.leagues}
_CORE = "https://sports.core.api.espn.com/v2/sports"

# (league prefix, call kwargs, capture)
_TEAMS = [
    ("nba", {}, "teams_core_nba"),
    ("nfl", {}, "teams_core_nfl"),
    ("mlb", {}, "teams_core_mlb"),
    ("nhl", {}, "teams_core_nhl"),
    ("soccer", {"league": "eng.1"}, "teams_core_soccer"),
    ("lacrosse", {"league": "pll"}, "teams_core_lacrosse"),
    ("golf", {"league": "tgl"}, "teams_core_golf"),
]
_STANDINGS = [
    ("nba", "standings_core_nba"),
    ("cfb", "standings_core_cfb"),
    ("mlb", "standings_core_mlb"),
    ("nhl", "standings_core_nhl"),
    ("soccer", "standings_core_soccer"),  # called with league="eng.1"
]
# season and athlete as recorded: a currently injured athlete per league
_INJURIES = [
    ("nba", 2027, 4873201, "athlete_injuries_nba"),
    ("nfl", 2026, 4698113, "athlete_injuries_nfl"),
    ("nhl", 2027, 5291946, "athlete_injuries_nhl"),
    ("mlb", 2026, 4837406, "athlete_injuries_mlb"),
]


def _capture(stem: str) -> dict:
    return json.loads((_FX / f"{stem}.json").read_text(encoding="utf-8"))


def _module(prefix: str):
    lg = _LEAGUES[prefix]
    pkg = f"sportsdataverse.{lg.group}.{prefix}" if lg.group else f"sportsdataverse.{prefix}"
    return importlib.import_module(f"{pkg}.{prefix}_espn_ext")


_SEEN: dict = {}


def _call(monkeypatch, prefix: str, fn_name: str, payload: dict, **kwargs):
    """Call the wrapper against a stub ``_get``; return (requested url, parsed frame).

    The query params it sent are left in ``_SEEN["params"]``."""
    mod = _module(prefix)
    _SEEN.clear()

    def fake_get(url, params=None, **_kw):
        _SEEN.update(url=url, params=dict(params or {}))
        return payload

    monkeypatch.setattr(mod, "_get", fake_get)
    frame = getattr(mod, fn_name)(**kwargs)
    return _SEEN.get("url"), frame


def _endpoint(short: str) -> spec.Endpoint:
    params = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
    api = spec.load_espn_api(generate.ENDPOINTS / "espn_core_v2.yaml", params)
    (ep,) = [e for e in api.endpoints if e.short == short]
    return ep


def _documented_columns(short: str, table: str | None = None) -> list:
    """The Returns-table columns of the schema the endpoint's ``returns_schema`` names (or of ``table``)."""
    ep = _endpoint(short)
    doc = yaml.safe_load((_SCHEMAS / f"{table or ep.returns_schema}.yaml").read_text(encoding="utf-8"))
    return [c["name"] for c in doc["columns"]]


def _base(prefix: str, kwargs: dict) -> str:
    lg = _LEAGUES[prefix]
    return f"{_CORE}/{lg.sport}/leagues/{kwargs.get('league', lg.league)}"


@pytest.mark.parametrize(("prefix", "kwargs", "stem"), _TEAMS, ids=[c[0] for c in _TEAMS])
def test_teams_core_returns_one_row_per_team_ref(monkeypatch, prefix, kwargs, stem):
    payload = _capture(stem)
    url, frame = _call(monkeypatch, prefix, f"espn_{prefix}_teams_core", payload, **kwargs)
    assert url == f"{_base(prefix, kwargs)}/teams"
    assert _SEEN["params"] == {"limit": 1000, "page": 1}
    assert frame["$ref"].to_list() == [item["$ref"] for item in payload["items"]]
    assert frame["count"].unique().to_list() == [payload["count"]]
    assert frame.columns == _documented_columns("teams_core")


@pytest.mark.parametrize(("prefix", "stem"), _STANDINGS, ids=[c[0] for c in _STANDINGS])
def test_standings_core_returns_the_standings_pointer(monkeypatch, prefix, stem):
    payload = _capture(stem)
    kwargs = {"league": "eng.1"} if prefix == "soccer" else {}
    url, frame = _call(monkeypatch, prefix, f"espn_{prefix}_standings_core", payload, **kwargs)
    assert url == f"{_base(prefix, kwargs)}/standings"
    assert frame["$ref"].to_list() == [payload["$ref"]]
    assert frame.columns == _documented_columns("standings_core")


@pytest.mark.parametrize(("prefix", "season", "athlete_id", "stem"), _INJURIES, ids=[c[0] for c in _INJURIES])
def test_player_injuries_requests_the_season_path(monkeypatch, prefix, season, athlete_id, stem):
    payload = _capture(stem)
    url, frame = _call(
        monkeypatch, prefix, f"espn_{prefix}_player_injuries", payload, season=season, athlete_id=athlete_id
    )
    assert url == f"{_base(prefix, {})}/seasons/{season}/athletes/{athlete_id}/injuries"
    assert _SEEN["params"] == {"limit": 1000, "page": 1}  # Core v2 pages at 25 without a limit
    assert [str(i) for i in frame["id"].to_list()] == [str(item["id"]) for item in payload["items"]]
    assert frame["status"].to_list() == [item["status"] for item in payload["items"]]
    assert frame["athlete_$ref"].to_list() == [item["athlete"]["$ref"] for item in payload["items"]]
    # The schema is written from the NBA capture; the other leagues' injury objects carry a few
    # optional keys more or fewer (MLB: no comments or details_location; NFL and MLB add
    # details_detail; NHL: no details_location or details_side).
    documented = _documented_columns("athlete_injuries", "athlete_injuries/nba")
    if prefix == "nba":
        assert frame.columns == documented
    else:
        core = {"$ref", "id", "status", "date", "athlete_$ref", "team_$ref", "type_name", "count", "page_count"}
        assert core <= set(frame.columns) <= set(documented) | {"details_detail"}


def test_player_injuries_takes_athlete_id_then_a_required_season(monkeypatch):
    """A call that passes only the athlete id positionally raises, instead of sending it as the season."""
    fn = _module("nba").espn_nba_player_injuries
    params = list(inspect.signature(fn).parameters)
    assert params[:2] == ["athlete_id", "season"]
    monkeypatch.setattr(_module("nba"), "_get", lambda *a, **k: pytest.fail("requested without a season"))
    with pytest.raises(TypeError, match="season"):
        fn(4873201)


def test_player_injuries_for_an_athlete_with_none_is_an_empty_frame(monkeypatch):
    # Core v2's answer, verbatim, for an athlete with no injury records that season (nba 3112335,
    # 2027, and nfl 3139477, 2026, both answered exactly this on 2026-12-03).
    payload = {"count": 0, "pageIndex": 0, "pageSize": 25, "pageCount": 0, "items": []}
    url, frame = _call(monkeypatch, "nba", "espn_nba_player_injuries", payload, season=2027, athlete_id=3112335)
    assert url.endswith("/seasons/2027/athletes/3112335/injuries")
    assert frame.height == 0 and frame.columns == _documented_columns("athlete_injuries", "athlete_injuries/nba")


def test_generic_athlete_injuries_table_equals_the_nba_capture():
    """The leagues without their own table fall back to the generic one, which ``--schemas`` writes from NBA."""
    docs = [
        yaml.safe_load((_SCHEMAS / f"{t}.yaml").read_text(encoding="utf-8"))
        for t in ("athlete_injuries", "athlete_injuries/nba")
    ]
    generic, nba = ([(c["name"], c["type"]) for c in d["columns"]] for d in docs)
    assert generic == nba


# The leagues whose Core v2 injuries route cannot work get no wrapper (``exclude_leagues``): nine
# answered HTTP 500 for every athlete tried and Core v2 lists no CFL athletes (seasons 2019-2023
# and 2026), checked 2026-12-04/05. The generic ``soccer`` family (league eng.1) keeps its wrapper.
_NO_PLAYER_INJURIES = {
    "mls", "ligamx", "ucl", "uel", "nwsl", "wc", "wwc", "college_baseball", "college_softball", "cfl",
}  # fmt: skip


def test_player_injuries_is_removed_for_the_leagues_whose_route_cannot_work():
    ep = _endpoint("athlete_injuries")
    emitting = {lg.prefix for lg in _CFG.leagues if lg.emits(ep)}
    assert sorted(emitting & _NO_PLAYER_INJURIES) == []
    assert {lg.prefix for lg in _CFG.leagues} >= _NO_PLAYER_INJURIES  # a prefix typo cannot pass vacuously
    assert {"soccer", "epl", "nba", "cfb", "ufl"} <= emitting
    # Exact: the slug-keyed exclusion drops these ten and nothing else (golf and lacrosse are left
    # out by their own endpoint allowlists), so a league sharing an excluded slug cannot slip by.
    in_scope = {lg.prefix for lg in _CFG.leagues if ep.scope in lg.scopes}
    assert in_scope - emitting == _NO_PLAYER_INJURIES | {"golf", "lacrosse"}
    for prefix in _NO_PLAYER_INJURIES:
        assert not hasattr(_module(prefix), f"espn_{prefix}_player_injuries"), prefix


def test_player_injuries_each_league_has_a_distinct_example():
    """Each league has its own example athlete, and no athlete id is copied to a second league.

    Where a league's route works at all, it answers 200 with an empty page for any athlete id, so a
    wrong-league example still "works"; before each league had its own, every league but
    nba/nfl/nhl/mlb showed the NBA athlete 4873201. That each athlete belongs to its league was
    checked live (see the YAML comments), not here: this test cannot tell two leagues' examples
    swapped, or an unused athlete of another league."""
    ep = _endpoint("athlete_injuries")
    emitting = {lg.prefix for lg in _CFG.leagues if lg.emits(ep)}
    examples = ep.league_example_args
    assert sorted(emitting - set(examples)) == []
    assert sorted(set(examples) - emitting) == []
    owners: dict = {}
    for prefix, args in examples.items():
        assert {"athlete_id", "season"} <= set(args), prefix
        owners.setdefault(str(args["athlete_id"]), []).append(prefix)
    assert {a: p for a, p in owners.items() if len(p) > 1} == {}
    assert owners.get(str(ep.example_args["athlete_id"])) == ["nba"]
