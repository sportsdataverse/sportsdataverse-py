"""The ESPN Core v2 cricket wrappers are deprecated: Core v2 serves no cricket.

``/v2/sports/cricket/leagues`` lists no leagues, and ``/v2/sports/cricket/leagues/8048`` (the IPL) answers
HTTP 400 "Invalid sport/league combination" on every route (checked live 2026-12-03). ``leagues.yaml``
deprecates the whole API for cricket through ``deprecated_apis``, so each of the 82 Core v2 cricket wrappers
warns when called, its docstring says so, and its reference page carries a deprecation notice.
"""

from __future__ import annotations

import dataclasses
import importlib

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
    assert len(_CORE) == 82
    for v in _CORE:
        assert v.deprecation, v.fn_name
        assert _REASON in v.league_deprecation, v.fn_name
        assert _REASON in v.docstring and "Deprecated: removed in" in v.docstring, v.fn_name


def test_no_other_wrapper_takes_the_cricket_reason():
    others = [v for v in _VIEWS if v.api_name != "espn_core_v2"]
    assert others and not any(v.league_deprecation or _REASON in v.docstring for v in others)
    for lg in _CFG.leagues:
        if lg.prefix != "cricket":
            assert not lg.deprecated_apis, lg.prefix


@pytest.mark.parametrize("view", _CORE, ids=[v.fn_name for v in _CORE])
def test_calling_a_core_v2_cricket_wrapper_warns(monkeypatch, view):
    mod = importlib.import_module("sportsdataverse.cricket.cricket_espn_ext")
    monkeypatch.setattr(mod, "_get", lambda url, params=None, **_kw: {})
    kwargs = {"league": _CRICKET.league, **view.example_args}
    if view.parser:
        kwargs["return_parsed"] = False
    with pytest.warns(DeprecationWarning, match=rf"{view.fn_name} is deprecated.*{_REASON}"):
        getattr(mod, view.fn_name)(**kwargs)


def test_a_deprecated_api_that_names_no_espn_api_is_refused():
    typo = dataclasses.replace(_CRICKET, deprecated_apis={"espn_core_v3": "no such API"})
    with pytest.raises(spec.SpecError, match="espn_core_v3"):
        generate._espn_league_views(typo, _APIS, _CFG.hosts)
