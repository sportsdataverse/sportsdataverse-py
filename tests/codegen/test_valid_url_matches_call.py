"""The reference docs' "Valid URL" is the URL the documented example call requests.

Offline: each generated wrapper is called with its example args against a stub
``_get`` that records the URL and params instead of fetching.
"""

from __future__ import annotations

import importlib
import re
from urllib.parse import urlencode

import pytest

from tools.codegen import generate, spec

_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_LEAGUES = {lg.prefix: lg for lg in _CFG.leagues}
_FLAT = [stem for stem, _ in generate.FLAT_APIS if (generate.ENDPOINTS / f"{stem}.yaml").exists()]


def _espn_views(prefix: str):
    lg = _LEAGUES[prefix]
    apis = [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", _PARAMS) for a in generate.ESPN_APIS]
    pkg = f"sportsdataverse.{lg.group}.{prefix}" if lg.group else f"sportsdataverse.{prefix}"
    return generate._espn_league_views(lg, apis, _CFG.hosts), f"{pkg}.{prefix}_espn_ext"


def _assert_valid_urls(monkeypatch, views, dotted: str, league: str = "") -> int:
    mod = importlib.import_module(dotted)
    seen: dict = {}
    # A runtime that rewrites the query before requesting (sihf_runtime._build_query, or
    # wta_runtime._route_query, which is also given the URL) puts THAT on the wire, so the documented
    # URL is compared with the query after the same rewrite. tests/test_league_feeds.py holds the
    # ``_route_query`` families' pages to the request their runtime really sends.
    runtime = importlib.import_module(mod._get.__module__)
    build, route = getattr(runtime, "_build_query", None), getattr(runtime, "_route_query", None)

    def fake_get(url, params=None, **_kw):
        seen.update(url=url, params=params or {})
        return {}

    monkeypatch.setattr(mod, "_get", fake_get)
    checked = 0
    for v in views:
        kwargs = {"league": league} if league else {}
        kwargs.update(v.example_args)
        if v.parser:
            kwargs["return_parsed"] = False
        fn = getattr(mod, v.fn_name)
        if getattr(v, "body_kind", "query") != "query":  # POST body endpoint: no fetchable URL, a curl example instead
            # the wrapper's runtime __doc__, not the escaped source text (a GraphQL query's ``\n`` is doubled there)
            assert not v.valid_url and v.curl_example and v.curl_example in (fn.__doc__ or ""), v.fn_name
            checked += 1
            continue
        if not v.valid_url:  # only when the example omits a required argument
            with pytest.raises(TypeError):
                fn(**kwargs)
            continue
        seen.clear()
        if getattr(v, "deprecation", None):  # a deprecated wrapper still requests the same URL, and says so
            with pytest.warns(DeprecationWarning, match=rf"{v.fn_name} is deprecated and will be removed"):
                fn(**kwargs)
        else:
            fn(**kwargs)
        query = {k: val for k, val in seen["params"].items() if val is not None}
        if build is not None:
            built = build(query)
            query = built[0] if isinstance(built, tuple) else built
        if route is not None:
            query = {k: val for k, val in route(seen["url"], query).items() if val is not None}
        got = seen["url"] + (f"?{urlencode(query, doseq=True)}" if query else "")
        assert v.valid_url == got, v.fn_name
        assert f"{v.fn_name}(" in v.example_call and v.valid_url in v.docstring, v.fn_name
        checked += 1
    return checked


@pytest.mark.parametrize("prefix", sorted(_LEAGUES))
def test_espn_valid_url_is_what_the_example_requests(monkeypatch, prefix):
    views, dotted = _espn_views(prefix)
    lg = _LEAGUES[prefix]
    league = lg.league if lg.league_param else ""
    if (
        league
    ):  # the example call must carry the required ``league`` argument (a route-specific example may pick its own)
        for v in views:
            assert v.example_call.startswith(f"{v.fn_name}(league={v.example_args.get('league', league)!r}"), v.fn_name
    assert _assert_valid_urls(monkeypatch, views, dotted, league) == len(views)


@pytest.mark.parametrize("stem", _FLAT)
def test_flat_valid_url_is_what_the_example_requests(monkeypatch, stem):
    prefix = dict(generate.FLAT_APIS)[stem]
    fa = spec.load_flat_api(generate.ENDPOINTS / f"{stem}.yaml", _PARAMS)
    dest = generate._flat_dest(prefix, fa.module).relative_to(generate.ROOT).with_suffix("")
    assert _assert_valid_urls(monkeypatch, generate._flat_views(fa, league_prefix=prefix), ".".join(dest.parts))


def test_core_child_resource_fills_every_path_token():
    views, _ = _espn_views("nba")
    by = {v.fn_name: v for v in views}
    base = "https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793"
    assert by["espn_nba_game_competition"].valid_url == base  # cid defaults to event_id
    assert by["espn_nba_game_odds"].valid_url == f"{base}/odds"
    # 15 is one of this game's two competitors (league_example_args nba); the base example's 4 is not, and 404s.
    assert by["espn_nba_game_team"].valid_url == f"{base}/competitors/15"


# A league whose ``endpoints:`` allowlist leaves ``summary`` out (golf, tennis, racing, MMA: no probe saw it answer) gets no
# summary wrapper; every other universal-scope league must have one.
@pytest.mark.parametrize(
    "prefix",
    sorted(
        p for p, lg in _LEAGUES.items() if "universal" in lg.scopes and (not lg.endpoints or "summary" in lg.endpoints)
    ),
)
def test_summary_documents_a_dict_of_section_frames(prefix):
    views, _ = _espn_views(prefix)
    summary = [v for v in views if v.short == "summary"]
    assert summary, prefix
    for v in summary:
        assert v.parsed_doc_md == "a dict of `polars.DataFrame`s keyed by summary section", v.fn_name
        assert "keyed by summary section by default" in v.docstring, v.fn_name


def test_a_league_whose_allowlist_drops_summary_has_no_summary_wrapper():
    """The other half of the parametrize above: an excluded league really has no summary wrapper."""
    for prefix, lg in sorted(_LEAGUES.items()):
        if "universal" in lg.scopes and lg.endpoints and "summary" not in lg.endpoints:
            views, _ = _espn_views(prefix)
            assert not [v.fn_name for v in views if v.short == "summary"], prefix


def test_body_curl_examples_show_the_wire_season():
    """HockeyAllsvenskan sends ``season - 1``; the documented curl request must show that value."""
    for stem in ("ha",):
        prefix = dict(generate.FLAT_APIS)[stem]
        fa = spec.load_flat_api(generate.ENDPOINTS / f"{stem}.yaml", _PARAMS)
        views = [
            v
            for v in generate._flat_views(fa, league_prefix=prefix)
            if v.curl_example and v.example_args.get("season") == 2026
        ]
        assert views, stem
        for v in views:
            assert '"season": "2025"' in v.curl_example or '"season": 2025' in v.curl_example, v.fn_name


def test_cba_get_examples_show_the_wire_season():
    """CBA takes the START year in the URL; ``season=2026`` in a wrapper call is ``season=2025`` there."""
    fa = spec.load_flat_api(generate.ENDPOINTS / "cba.yaml", _PARAMS)
    views = [v for v in generate._flat_views(fa, league_prefix="cba") if v.example_args.get("season") == 2026]
    wire = re.compile(r"[?&]season=2025\b|/seasons/2025/")  # the squad route has the season in its path
    assert views and all(wire.search(v.valid_url) and "2026" not in v.valid_url for v in views), [
        v.valid_url for v in views
    ]


def test_rst_normalisation_keeps_a_literal_that_starts_with_an_underscore():
    n = generate._normalize_rst
    assert n("plus ``_request`` (the id)") == "plus `_request` (the id)"
    assert n("in ``_PBP_COLS``.") == "in `_PBP_COLS`."
    assert n("see `the docs <https://x.test>`_ now") == "see [the docs](https://x.test) now"
    assert n("dangling `_ here") == "dangling  here"
