"""The ``league`` argument and the ``See Also`` block of a generated ESPN wrapper's docstring.

- A ``league_param`` family (soccer, cricket, lacrosse, golf) takes ``league`` as its first argument, so every
  one of its wrappers documents it under ``Args`` (what it is, that it is required, where a valid slug comes from).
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


def _module_docs(prefix: str) -> tuple[list[str], dict[str, str]]:
    """``(__all__, {wrapper name: docstring})`` of ``<prefix>_espn_ext.py``, parsed from the file."""
    home = generate._league_module(prefix).replace(".", "/")
    tree = ast.parse((generate.ROOT / "sportsdataverse" / home / f"{prefix}_espn_ext.py").read_text(encoding="utf-8"))
    names: list[str] = []
    docs: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "__all__" for t in node.targets):
            names = [ast.literal_eval(e) for e in node.value.elts]
        elif isinstance(node, ast.FunctionDef):
            docs[node.name] = ast.get_docstring(node) or ""
    return names, docs


_LEAGUE_PARAM = [lg.prefix for lg in _CFG.leagues if lg.league_param]
_ALL_PREFIXES = [lg.prefix for lg in _CFG.leagues]


def test_the_league_param_families_are_the_four_the_tests_assume():
    assert _LEAGUE_PARAM == ["soccer", "cricket", "lacrosse", "golf"]


@pytest.mark.parametrize("prefix", _LEAGUE_PARAM)
def test_every_league_param_wrapper_documents_league(prefix):
    names, docs = _module_docs(prefix)
    assert len(names) > 20, prefix  # non-vacuous: lacrosse and golf are the thin ones
    slug_doc = next(lg.slug_doc for lg in _CFG.leagues if lg.prefix == prefix)
    assert slug_doc, prefix
    for name in names:
        args = docs[name].split("Args:\n", 1)[1].split("\n\n", 1)[0].splitlines()
        # the first Args entry, as the signature's first parameter
        assert args[0].startswith("    league: ESPN league slug, e.g. "), (name, args[0])
        assert "(required; no default)" in args[0], (name, args[0])
        assert args[0].endswith(slug_doc), (name, args[0])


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
            else:
                assert not docs[target].startswith("Deprecated"), (prefix, name, target)


def test_see_also_is_not_vacuous_and_follows_the_example():
    seen = 0
    for prefix in _ALL_PREFIXES:
        names, docs = _module_docs(prefix)
        for name in names:
            doc = docs[name]
            if "See Also:" in doc:
                seen += 1
                assert doc.index("Example:") < doc.index("See Also:"), (prefix, name)
                assert _FUNC_REF.search(doc), (prefix, name)
    assert seen > 500, seen  # siblings across every league, plus the deprecated wrappers' replacements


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


def test_a_league_that_does_not_emit_a_sibling_does_not_name_it():
    # golf emits leaders but not leaders_core; the Core v2 cricket wrappers are deprecated, so no one names them
    _, golf = _module_docs("golf")
    assert "leaders_core" not in golf["espn_golf_leaders"]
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
