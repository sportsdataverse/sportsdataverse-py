"""The ESPN Core v2 cricket wrappers are deprecated: Core v2 serves no cricket.

``/v2/sports/cricket/leagues`` lists no leagues, and ``/v2/sports/cricket/leagues/8048`` (the IPL) answers
HTTP 400 "Invalid sport/league combination" on every route (checked live 2026-12-03). ``leagues.yaml``
deprecates the whole API for cricket through ``deprecated_apis``, so each Core v2 cricket wrapper (82 of them)
warns when called, its docstring says so, and its reference page carries a deprecation notice.
"""

from __future__ import annotations

import dataclasses
import importlib
import re

import pytest

from tools.codegen import generate, spec

_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_APIS = [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", _PARAMS) for a in generate.ESPN_APIS]
_CRICKET = next(lg for lg in _CFG.leagues if lg.prefix == "cricket")
_VIEWS = generate._espn_league_views(_CRICKET, _APIS, _CFG.hosts)
_CORE = [v for v in _VIEWS if v.api_name == "espn_core_v2"]
_REASON = "ESPN Core v2 serves no cricket"


def test_every_core_v2_cricket_wrapper_is_deprecated_with_the_reason():
    assert len(_CORE) > 50  # the whole Core v2 surface (82 on 2026-12-03), not a vacuous match
    for v in _CORE:
        assert v.deprecation, v.fn_name
        assert _REASON in v.league_deprecation, v.fn_name
        assert _REASON in v.docstring and "Deprecated: removed in" in v.docstring, v.fn_name


def test_only_the_deprecated_api_takes_the_reason():
    for lg in _CFG.leagues:
        for v in generate._espn_league_views(lg, _APIS, _CFG.hosts):
            assert bool(v.league_deprecation) == (v.api_name in lg.deprecated_apis), (lg.prefix, v.fn_name)
    # outside Core v2 the reason appears only where a dead replacement was dropped (Site v2 team_leaders)
    for v in _VIEWS:
        if v.api_name != "espn_core_v2" and _REASON in v.docstring:
            assert v.deprecation and "is deprecated for this league too" in v.deprecation["extra"], v.fn_name


def test_no_deprecated_wrapper_names_a_deprecated_replacement():
    """Site v2 ``team_leaders`` named the Core v2 ``season_type_leaders``, deprecated for cricket."""
    for lg in _CFG.leagues:
        views = generate._espn_league_views(lg, _APIS, _CFG.hosts)
        deprecated = {v.fn_name for v in views if v.deprecation}
        for v in views:
            if v.deprecation:
                assert v.deprecation["replacement"] not in deprecated, (lg.prefix, v.fn_name)


def test_the_wrappers_the_reason_points_to_exist_and_are_not_deprecated():
    named = set(re.findall(r"espn_cricket_\w+", _CRICKET.deprecated_apis["espn_core_v2"]))
    live = {v.fn_name for v in _VIEWS if not v.deprecation}
    assert named and named <= live, named - live


@pytest.mark.parametrize("view", _CORE, ids=[v.fn_name for v in _CORE])
def test_calling_a_core_v2_cricket_wrapper_warns(monkeypatch, view):
    mod = importlib.import_module("sportsdataverse.cricket.cricket_espn_ext")
    monkeypatch.setattr(mod, "_get", lambda url, params=None, **_kw: {})
    kwargs = {"league": _CRICKET.league, **view.example_args}
    if view.parser:
        kwargs["return_parsed"] = False
    with pytest.warns(DeprecationWarning, match=rf"{view.fn_name} is deprecated.*{_REASON}"):
        getattr(mod, view.fn_name)(**kwargs)


def test_the_league_reason_comes_first_and_drops_a_dead_replacement():
    ep = next(e for api in _APIS for e in api.endpoints)
    ep = dataclasses.replace(ep, deprecated={"replacement": "old", "note": "Endpoint note."})
    dep, extras = generate._deprecation(ep, {"old": "espn_x_old"}, None, "League reason.", {"espn_x_old": "Dead."})
    assert dep["replacement"] is None
    assert dep["extra"] == "League reason. Endpoint note."
    assert extras["notes"][0].startswith("Deprecated: removed in")
    # without a league reason, the dropped replacement is named first, ahead of the endpoint note
    dep, _ = generate._deprecation(ep, {"old": "espn_x_old"}, None, None, {"espn_x_old": "Dead."})
    assert dep["replacement"] is None
    assert dep["extra"].startswith("Its replacement espn_x_old is deprecated for this league too")
    assert dep["extra"].endswith("Endpoint note.")


@pytest.mark.parametrize("note", [None, "", "   "])
def test_a_deprecated_api_without_a_reason_is_refused(note):
    with pytest.raises(spec.SpecError, match="needs a reason"):
        spec._deprecated_apis({"prefix": "cricket", "deprecated_apis": {"espn_core_v2": note}})


@pytest.mark.parametrize("raw", [["espn_core_v2"], "espn_core_v2"])
def test_deprecated_apis_that_is_not_a_mapping_is_refused(raw):
    with pytest.raises(spec.SpecError, match="must map"):
        spec._deprecated_apis({"prefix": "cricket", "deprecated_apis": raw})


def test_a_deprecated_api_that_names_no_espn_api_is_refused():
    typo = dataclasses.replace(_CRICKET, deprecated_apis={"espn_core_v3": "no such API"})
    with pytest.raises(spec.SpecError, match="espn_core_v3"):
        generate._espn_league_views(typo, _APIS, _CFG.hosts)
