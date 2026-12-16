"""Dead flat-API routes warn on every call and name their replacement (probed live 2026-12-15).

The evidence for each sits in its endpoint YAML ``deprecated.note``; these tests pin that the generated
wrapper warns before it requests anything, so no network is touched (``_get`` is stubbed).
"""

from __future__ import annotations

import importlib
import inspect

import pytest

_DEAD = [
    ("sportsdataverse.mlb.mlb_api", "mlb_analytics_games", {}, None),
    ("sportsdataverse.mlb.mlb_api", "mlb_analytics_guids", {}, None),
    ("sportsdataverse.mlb.mlb_api", "mlb_game_color", {"game_pk": "823570"}, "mlb_pbp"),
    ("sportsdataverse.mlb.mlb_api", "mlb_game_color_diff", {"game_pk": "823570"}, "mlb_pbp"),
    ("sportsdataverse.mlb.mlb_api", "mlb_game_color_timestamps", {"game_pk": "823570"}, "mlb_game_timestamps"),
    ("sportsdataverse.mlb.mlb_api", "mlb_game_guids", {"game_pk": "823570"}, "mlb_pbp"),
    ("sportsdataverse.mlb.mlb_api", "mlb_play_analytics", {"game_pk": "823570", "guid": "x"}, "mlb_pbp"),
    (
        "sportsdataverse.mlb.mlb_api",
        "mlb_play_context_metrics_averages",
        {"game_pk": "823570", "guid": "x"},
        "mlb_game_context_metrics",
    ),
    ("sportsdataverse.mlb.mlb_api", "mlb_stats_metrics", {}, None),
    ("sportsdataverse.mlb.mlb_api", "mlb_umpire_games", {"umpire_id": "668915"}, None),
    ("sportsdataverse.nhl.nhl_api_web", "nhl_where_to_watch", {}, "nhl_postal_lookup"),
    ("sportsdataverse.nhl.nhl_records", "nhl_records_skater_career_leaders", {}, "nhl_records_skater_career_stats"),
]


@pytest.mark.parametrize(("module", "fn", "kwargs", "replacement"), _DEAD, ids=[d[1] for d in _DEAD])
def test_dead_route_warns_and_names_its_replacement(monkeypatch, module, fn, kwargs, replacement):
    mod = importlib.import_module(module)
    monkeypatch.setattr(mod, "_get", lambda *a, **k: {})
    with pytest.warns(DeprecationWarning, match="2026-12-15") as caught:
        getattr(mod, fn)(return_parsed=False, **kwargs)
    message = str(caught[0].message)
    assert fn in message
    if replacement:
        assert replacement in message


def _family(stem: str, module: str):
    """Every wrapper of a flat API whose host refuses public requests, called with its documented example."""
    import yaml

    from tools.codegen.generate import ENDPOINTS

    doc = yaml.safe_load((ENDPOINTS / f"{stem}.yaml").read_text(encoding="utf-8"))
    mod = importlib.import_module(module)
    names = {e["short"]: e for e in doc["endpoints"]}
    fns = [n for n in getattr(mod, "__all__", []) if callable(getattr(mod, n, None))]
    assert len(fns) == len(names)  # one generated wrapper per endpoint
    return [(module, fn, names) for fn in fns]


_DEAD_FAMILIES = [
    # data.sihf.ch: HTTP 403 "Public access to this API is not allowed" on every route (2026-12-15)
    *_family("sihf_api_web", "sportsdataverse.hockey.sihf.sihf_api_web"),
    # miniappapi.tbf.org.tr: HTTP 403 Cloudflare bot challenge on every route (2026-12-15)
    *_family("tbf", "sportsdataverse.basketball.tbf.tbf"),
]


@pytest.mark.parametrize(("module", "fn", "eps"), _DEAD_FAMILIES, ids=[d[1] for d in _DEAD_FAMILIES])
def test_refused_family_warns_before_it_requests(monkeypatch, module, fn, eps):
    mod = importlib.import_module(module)
    calls: list = []

    def refuse(*a, **k):
        calls.append(a)
        raise RuntimeError("stubbed: the host refuses public requests")

    monkeypatch.setattr(mod, "_get", refuse)
    sig = inspect.signature(getattr(mod, fn))
    short = max((sh for sh in eps if fn.endswith("_" + sh)), key=len)  # the longest short the name ends with
    example = eps[short].get("example_args") or {}
    kwargs = {k: v for k, v in example.items() if k in sig.parameters}
    with pytest.warns(DeprecationWarning, match="2026-12-15"), pytest.raises(RuntimeError, match="stubbed"):
        getattr(mod, fn)(**kwargs, return_parsed=False)
    assert len(calls) == 1  # the warning comes first, then the (refused) request
