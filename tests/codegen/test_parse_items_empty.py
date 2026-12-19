"""An empty page from a Core v2 list wrapper is a zero-row frame with the documented columns.

``parse_items`` serves every Core v2 list endpoint (``teams_core``, ``athlete_injuries``, ``venues``, ...),
so on its own it cannot know which table an empty page should take, and it gave a frame with no columns.
The generated wrappers now pass their table as ``documented_table=``, as they already do for the
single-table parsers (``parse_teams``, ``parse_scoreboard``), so an athlete with no injuries that season
(``{"count": 0, "items": []}``, Core v2's answer on 2026-12-03) still has the documented columns.
"""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import pandas as pd
import pytest

from tests.conftest import documented_schema
from tools.codegen import generate, spec
from sportsdataverse._common_espn_parsers import parse_items
from sportsdataverse.errors import SchemaDriftWarning

_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_APIS = [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", _PARAMS) for a in generate.ESPN_APIS]
_ENDPOINTS = {(name, ep.short): ep for name, api in zip(generate.ESPN_APIS, _APIS) for ep in api.endpoints}
_FIX = Path(__file__).parents[1] / "fixtures" / "espn"
_EMPTY_PAGE = {"count": 0, "pageIndex": 0, "pageSize": 25, "pageCount": 0, "items": []}
_ITEMS_VIEWS = [
    (lg, v)
    for lg in _CFG.leagues
    for v in generate._documented_espn_views(lg, _APIS, _CFG.hosts)
    if v.parser == "parse_items"
]


def test_a_wrapper_passes_its_table_exactly_when_the_table_has_columns():
    passed = [(lg.prefix, v.fn_name) for lg, v in _ITEMS_VIEWS if v.documented_table]
    assert len(passed) > 300  # every league's teams_core, venues, seasons, ... (not a vacuous match)
    for lg, v in _ITEMS_VIEWS:
        ep = _ENDPOINTS[(v.api_name, v.short)]
        table = generate.reference_schema(ep.returns_schema, v.schema_league) if ep.returns_schema else {}
        assert bool(v.documented_table) == bool(table.get("columns")), (lg.prefix, v.fn_name)


@pytest.mark.parametrize("payload", [_EMPTY_PAGE, {}, None, {"items": None}, {"entries": []}, {"items": [None]}])
def test_parse_items_empty_takes_the_documented_table(payload):
    out = parse_items(payload, documented_table="teams_core")
    assert out.height == 0 and dict(out.schema) == documented_schema("teams_core")
    pdf = parse_items(payload, return_as_pandas=True, documented_table="athlete_injuries")
    assert isinstance(pdf, pd.DataFrame) and len(pdf) == 0
    assert list(pdf.columns) == list(documented_schema("athlete_injuries"))
    # the envelope columns are nullable Int64, as on a non-empty page
    assert [str(pdf[c].dtype) for c in ("count", "page_count")] == ["Int64", "Int64"]


def test_items_that_are_not_objects_warn_and_take_the_documented_table():
    with pytest.warns(SchemaDriftWarning, match="parse_items"):
        out = parse_items({"items": [1, 2]}, documented_table="athlete_injuries")
    assert out.height == 0 and dict(out.schema) == documented_schema("athlete_injuries")


@pytest.mark.parametrize("league", ["nfl", "mlb", "nhl"])
def test_athlete_injuries_takes_the_leagues_own_capture(league):
    """NFL and MLB add details_detail, MLB carries no comments, NHL no location or side (their fixtures)."""
    views = [v for lg, v in _ITEMS_VIEWS if lg.prefix == league and v.short == "athlete_injuries"]
    assert [v.documented_table for v in views] == [f"athlete_injuries/{league}"]
    parsed = parse_items(json.loads((_FIX / f"athlete_injuries_{league}.json").read_text("utf-8")))
    assert parsed.columns == list(documented_schema(f"athlete_injuries/{league}"))


def test_parse_items_without_a_table_still_gives_no_columns():
    assert parse_items(_EMPTY_PAGE).width == 0


def test_a_non_empty_page_ignores_the_table():
    page = {"count": 1, "pageCount": 1, "items": [{"$ref": "http://x/teams/1"}]}
    out = parse_items(page, documented_table="athlete_injuries")
    assert out.columns == ["$ref", "count", "page_count"] and out.height == 1


def _module(lg):
    pkg = f"sportsdataverse.{lg.group}.{lg.prefix}" if lg.group else f"sportsdataverse.{lg.prefix}"
    return importlib.import_module(f"{pkg}.{lg.prefix}_espn_ext")


def test_every_generated_items_wrapper_returns_its_documented_empty_frame(monkeypatch):
    """Each wrapper, called with its example args against an empty Core v2 page, carries its table."""
    import warnings

    checked = 0
    for lg, v in _ITEMS_VIEWS:
        if not v.documented_table:
            continue
        mod = _module(lg)
        monkeypatch.setattr(mod, "_get", lambda *a, **k: dict(_EMPTY_PAGE))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # deprecated wrappers still parse
            league = {"league": lg.league} if lg.league_param else {}
            out = getattr(mod, v.fn_name)(**{**league, **v.example_args})
        assert out.height == 0 and dict(out.schema) == documented_schema(v.documented_table), (lg.prefix, v.fn_name)
        checked += 1
    assert checked > 300
