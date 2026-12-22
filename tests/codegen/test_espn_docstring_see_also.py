"""The ``league`` argument and the ``See Also`` block of a generated ESPN wrapper's docstring.

- A ``league_param`` family (soccer, cricket, golf, racing, ...) takes ``league`` as its first argument, so
  every one of its wrappers documents it under ``Args`` (what it is, that it is required, where a valid slug comes from).
- ``See Also`` names sibling wrappers of the SAME generated module, by one rule: a deprecated wrapper names its
  replacement, any other wrapper names the endpoint's declared ``related`` siblings. A name the module lacks, or
  one that itself warns, is never rendered.

The checks read the generated modules on disk (parsed, never imported: the wrappers need the HTTP stack), which
the codegen drift gate keeps equal to what the generator renders.
"""

from __future__ import annotations

import ast
import dataclasses
import re

import pytest

from tools.codegen import generate, spec

_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_APIS = [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", _PARAMS) for a in generate.ESPN_APIS]
_FUNC_REF = re.compile(r"^\s+\* :func:`(\w+)` - \S", re.MULTILINE)


def _module_funcs(prefix: str) -> tuple[list[str], dict[str, ast.FunctionDef]]:
    """``(__all__, {wrapper name: its def})`` of ``<prefix>_espn_ext.py``, parsed from the file."""
    home = generate._league_module(prefix).replace(".", "/")
    tree = ast.parse((generate.ROOT / "sportsdataverse" / home / f"{prefix}_espn_ext.py").read_text(encoding="utf-8"))
    names: list[str] = []
    funcs: dict[str, ast.FunctionDef] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "__all__" for t in node.targets):
            names = [ast.literal_eval(e) for e in node.value.elts]
        elif isinstance(node, ast.FunctionDef):
            funcs[node.name] = node
    return names, funcs


def _module_docs(prefix: str) -> tuple[list[str], dict[str, str]]:
    """``(__all__, {wrapper name: docstring})`` of ``<prefix>_espn_ext.py``."""
    names, funcs = _module_funcs(prefix)
    return names, {n: ast.get_docstring(f) or "" for n, f in funcs.items()}


_LEAGUE_PARAM = [lg.prefix for lg in _CFG.leagues if lg.league_param]
_ALL_PREFIXES = [lg.prefix for lg in _CFG.leagues]


def test_the_league_param_families_are_the_ones_the_tests_assume():
    assert set(_LEAGUE_PARAM) == {
        "soccer",
        "cricket",
        "lacrosse",
        "golf",
        "tennis",
        "racing",
        "mma",
        "rugby",
        "rugby_league",
        "volleyball",
        "water_polo",
        "field_hockey",
        "australian_football",
    }


@pytest.mark.parametrize("prefix", _LEAGUE_PARAM)
def test_every_league_param_wrapper_documents_league(prefix):
    names, funcs = _module_funcs(prefix)
    assert len(names) > 20, prefix  # non-vacuous: water polo is the thinnest
    slug_doc = next(lg.slug_doc for lg in _CFG.leagues if lg.prefix == prefix)
    assert slug_doc, prefix
    for name in names:
        fn = funcs[name]
        doc = ast.get_docstring(fn) or ""
        # the signature: ``league`` is the first positional argument and has no default
        a = fn.args
        assert a.args[0].arg == "league" and len(a.defaults) < len(a.args), name
        # the first Args entry documents it: the slug the wrapper's own Example calls, required, where to find one
        args = doc.split("Args:\n", 1)[1].split("\n\n", 1)[0].splitlines()
        m = re.fullmatch(r"    league: ESPN league slug, e\.g\. '([^']+)' \(required; no default\)\. (.+)", args[0])
        assert m, (name, args[0])
        assert m.group(2) == slug_doc, (name, args[0])
        example = re.search(rf"^\s+{name}\(league='([^']+)'", doc, re.MULTILINE)
        assert example and example.group(1) == m.group(1), (name, m.group(1), example and example.group(1))
        (bound,) = [ln for ln in doc.splitlines() if ln.startswith("Bound to sport=")]
        assert "e.g." not in bound, name  # the Args entry is the one place that says which slug


def test_a_wrapper_whose_example_names_another_league_documents_that_league():
    _, golf = _module_docs("golf")
    assert "league: ESPN league slug, e.g. 'tgl' " in golf["espn_golf_standings"]
    assert "league: ESPN league slug, e.g. 'pga' " in golf["espn_golf_scoreboard"]
    _, lacrosse = _module_docs("lacrosse")
    assert "e.g. 'mens-college-lacrosse' " in lacrosse["espn_lacrosse_rankings"]


def test_a_fixed_league_family_documents_no_league_argument():
    names, docs = _module_docs("nba")
    assert not [n for n in names if re.search(r"^\s+league:", docs[n], re.MULTILINE)]


@pytest.mark.parametrize("prefix", _ALL_PREFIXES)
def test_every_see_also_target_is_a_live_wrapper_of_the_same_module(prefix):
    names, docs = _module_docs(prefix)
    for name in names:
        for target in _FUNC_REF.findall(docs[name]):
            assert target in names, (prefix, name, target)
            assert target != name, (prefix, name)
            # a sibling that warns is never named, unless it IS the deprecated wrapper's replacement
            if docs[name].startswith("Deprecated"):
                assert f"use ``{target}`` instead." in docs[name].split("\n", 1)[0], (prefix, name, target)
                assert not docs[target].startswith("Deprecated"), (prefix, name, target)  # a replacement that works
            else:
                assert not docs[target].startswith("Deprecated"), (prefix, name, target)


# a related note names the API of the sibling it points at: the label, and what its ``_get`` URL must contain
_API_LABEL = {
    "Site v2": "/apis/site/v2/",
    "Web v3": "/apis/common/v3/",
    "Core v2": "sports.core.api.espn.com/v2/",
    "``/apis/v2``": "/apis/v2/",
}
_EP = {e.short: e for api in _APIS for e in api.endpoints}
_VIEWS = {lg.prefix: {v.short: v for v in generate._espn_league_views(lg, _APIS, _CFG.hosts)} for lg in _CFG.leagues}


def _expected_rows():
    """``(prefix, wrapper, sibling wrapper, note)`` for every ``related`` pair a league emits, whole and live."""
    for prefix, views in _VIEWS.items():
        for short, v in views.items():
            if v.deprecation is not None:
                continue
            for sibling, note in _EP[short].related.items():
                w = views.get(sibling)
                if w is not None and w.deprecation is None:
                    yield prefix, v.fn_name, w.fn_name, note


def test_every_declared_pair_is_a_see_also_row_wherever_both_wrappers_are_live():
    rows = list(_expected_rows())
    assert len(rows) > 300, len(rows)
    docs = {p: _module_docs(p)[1] for p in _ALL_PREFIXES}
    for prefix, fn, sibling, note in rows:
        assert f"* :func:`{sibling}` - {note}" in docs[prefix][fn], (prefix, fn, sibling)
    # nothing else: each module's :func: rows are these plus the deprecated wrappers' replacements
    replaced = sum(
        1 for views in _VIEWS.values() for v in views.values() if v.deprecation and v.deprecation["replacement"]
    )
    on_disk = sum(len(_FUNC_REF.findall(d)) for p in _ALL_PREFIXES for d in docs[p].values())
    assert on_disk == len(rows) + replaced, (on_disk, len(rows), replaced)


def test_a_related_note_names_the_api_of_the_wrapper_it_points_at():
    for short, ep in _EP.items():
        for sibling, note in ep.related.items():
            labels = [lb for lb in _API_LABEL if lb in note]
            assert labels, (short, sibling, note)  # a note says which API the sibling comes from
            target = next(v for views in _VIEWS.values() for k, v in views.items() if k == sibling)
            for lb in labels:
                assert _API_LABEL[lb] in target.host_url + "/", (short, sibling, lb, target.host_url)


def test_see_also_follows_the_example():
    for prefix in _ALL_PREFIXES:
        names, docs = _module_docs(prefix)
        for name in names:
            if "See Also:" in docs[name]:
                assert docs[name].index("Example:") < docs[name].index("See Also:"), (prefix, name)
                assert _FUNC_REF.search(docs[name]), (prefix, name)


def test_the_player_injuries_example_names_the_league_feed_and_back():
    _, docs = _module_docs("nba")
    assert "* :func:`espn_nba_injuries` - " in docs["espn_nba_player_injuries"]
    assert "* :func:`espn_nba_player_injuries` - " in docs["espn_nba_injuries"]
    _, soccer = _module_docs("soccer")
    assert "* :func:`espn_soccer_injuries` - " in soccer["espn_soccer_player_injuries"]


def test_a_deprecated_wrapper_names_only_its_replacement():
    _, docs = _module_docs("nba")
    doc = docs["espn_nba_team_injuries"]
    assert _FUNC_REF.findall(doc) == ["espn_nba_injuries"]
    # no replacement, no See Also
    assert "See Also:" not in docs["espn_nba_team_history"]


def test_leaders_pairs_with_the_season_type_leaders_not_the_all_time_leaders():
    _, nba = _module_docs("nba")
    assert _FUNC_REF.findall(nba["espn_nba_leaders"]) == ["espn_nba_season_type_leaders"]
    assert _FUNC_REF.findall(nba["espn_nba_season_type_leaders"]) == ["espn_nba_leaders"]
    assert "See Also:" not in nba["espn_nba_leaders_core"]  # all-time career leaders, nba/nfl/nhl/mlb only
    for lg in _CFG.leagues:  # the pair is whole wherever ``leaders`` is emitted
        shorts = {v.short for v in generate._espn_league_views(lg, _APIS, _CFG.hosts)}
        assert "leaders" not in shorts or "season_type_leaders" in shorts, lg.prefix


def test_a_league_that_does_not_emit_a_sibling_does_not_name_it():
    # golf emits standings but not standings_core; the Core v2 cricket wrappers are deprecated, so no one names them
    _, golf = _module_docs("golf")
    assert "standings_core" not in golf["espn_golf_standings"]
    _, cricket = _module_docs("cricket")
    assert "See Also:" not in cricket["espn_cricket_standings_core"]
    assert "espn_cricket_standings_core" not in cricket["espn_cricket_standings"]


def _with_related(short: str, related: dict) -> list:
    out = []
    for api in _APIS:
        eps = [dataclasses.replace(e, related=related) if e.short == short else e for e in api.endpoints]
        out.append(dataclasses.replace(api, endpoints=eps))
    return out


def test_a_one_sided_related_pair_is_refused():
    apis = _with_related("athlete_injuries", {"injuries": "x.", "news": "y."})  # news does not list it back
    with pytest.raises(spec.SpecError, match="does not list athlete_injuries back"):
        spec.validate_league_keys(apis, _CFG)


def test_a_related_short_that_is_no_endpoint_is_refused():
    with pytest.raises(spec.SpecError, match="is no other endpoint"):
        spec.validate_league_keys(_with_related("injuries", {"no_such_endpoint": "x."}), _CFG)
    with pytest.raises(spec.SpecError, match="is no other endpoint"):
        spec.validate_league_keys(_with_related("injuries", {"injuries": "x."}), _CFG)


def test_a_related_note_must_be_one_line():
    with pytest.raises(spec.SpecError, match="one-line note"):
        spec.validate_league_keys(_with_related("injuries", {"athlete_injuries": "two\nlines"}), _CFG)


def test_the_declared_related_pairs_validate():
    spec.validate_league_keys(_APIS, _CFG)


def test_slug_doc_is_required_for_a_league_param_family_and_only_for_one():
    with pytest.raises(spec.SpecError, match="slug_doc is required for, and only for"):
        spec._slug_doc({"prefix": "x", "league_param": True})
    with pytest.raises(spec.SpecError, match="slug_doc is required for, and only for"):
        spec._slug_doc({"prefix": "x", "slug_doc": "a slug"})
    assert spec._slug_doc({"prefix": "x", "league_param": True, "slug_doc": " a\n slug "}) == "a slug"


def test_a_malformed_related_names_the_endpoint():
    for raw in (["injuries"], "injuries", {"injuries": 3}, {1: "x."}):
        with pytest.raises(spec.SpecError, match=r"espn_site_v2.yaml news: related must map"):
            spec._related(raw, "espn_site_v2.yaml news")
    assert spec._related(None, "x") == {}
    assert spec._related({"a": " one\n  line "}, "x") == {"a": "one line"}


def test_a_deprecated_endpoint_takes_and_is_named_by_no_related_sibling():
    dep = {"note": "gone."}

    def with_ep(short, **kw):
        out = []
        for api in _APIS:
            eps = [dataclasses.replace(e, **kw) if e.short == short else e for e in api.endpoints]
            out.append(dataclasses.replace(api, endpoints=eps))
        return out

    both = with_ep("injuries", deprecated=dep)  # athlete_injuries lists injuries, which is now deprecated
    with pytest.raises(spec.SpecError, match="takes no related sibling and is named by none"):
        spec.validate_league_keys(both, _CFG)


def test_a_deprecated_replacement_must_not_itself_be_deprecated():
    out = []
    for api in _APIS:
        eps = [
            dataclasses.replace(e, related={}, deprecated={"note": "gone."}) if e.short == "team" else e
            for e in api.endpoints
        ]
        eps = [dataclasses.replace(e, related={}) if e.short == "team_core" else e for e in eps]
        out.append(dataclasses.replace(api, endpoints=eps))
    # team_record names ``team`` as its replacement
    with pytest.raises(spec.SpecError, match="deprecated replacement 'team' is deprecated too"):
        spec.validate_league_keys(out, _CFG)


def test_a_slug_doc_that_is_not_a_string_is_refused():
    with pytest.raises(spec.SpecError, match="slug_doc must be a string"):
        spec._slug_doc({"prefix": "x", "league_param": True, "slug_doc": ["a", "slug"]})
