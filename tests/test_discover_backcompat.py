"""discover.function_count / list_functions keep flat-leaf keys + accept legacy flat names."""

from __future__ import annotations

from sportsdataverse.discover import function_count, list_functions


def test_function_count_keys_are_flat_leaves():
    counts = function_count()
    # moved leagues are keyed by their flat leaf, not the dotted nested path
    assert "ufl" in counts and "football.ufl" not in counts
    assert "epl" in counts and "soccer.epl" not in counts
    assert "mch" in counts and "ahl" in counts


def test_function_count_accepts_legacy_flat_league_name():
    # both the flat leaf and the major still resolve
    assert function_count(league="ufl") > 0
    assert function_count(league="epl") > 0
    assert function_count(league="nba") > 0


def test_list_functions_flat_league_filter():
    fns = list_functions(league="ufl")
    assert isinstance(fns, list) and fns
    assert fns == list_functions()["ufl"]


def test_discovery_excludes_dependency_imports_but_keeps_sdv_aliases_and_partials():
    names = list_functions()
    assert {"Any", "Booster", "DMatrix", "Literal", "overload"}.isdisjoint(set().union(*names.values()))
    assert "ValueKey" in names["mbb"]
    assert "pwhl_xg" in names["pwhl"]
    assert "wbb_shot_quality" in names["wbb"]


def test_single_league_results_match_grouped_search_and_counts():
    counts = function_count()
    parsers = list_functions(parsers_only=True)
    wrappers = list_functions(wrappers_only=True)
    for league, names in list_functions().items():
        assert list_functions(league.upper()) == sorted(set(names)) == names
        assert counts[league] == function_count(league) == len(names)
        assert parsers.get(league, []) == [name for name in names if name.startswith("parse_")]
        assert wrappers.get(league, []) == [name for name in names if not name.startswith("parse_")]


def test_reexported_third_party_objects_are_not_sdv_functions():
    import functools
    import typing

    from sportsdataverse.discover import _is_reexport

    def sdv_fn():
        pass

    assert _is_reexport("Any", typing.Any) and _is_reexport("lru_cache", functools.lru_cache)
    # SDV names whose __module__ is stdlib: a partial, and a type alias
    assert not _is_reexport("pwhl_xg", functools.partial(sdv_fn))
    assert not _is_reexport("ValueKey", typing.Literal["a", "b"])
    assert not _is_reexport("sdv_fn", sdv_fn)


def test_every_documented_league_is_counted():
    """function_count() covers the registry the docs site reads, not a hand-kept subset (it once skipped 60 of 105)."""
    import json
    from pathlib import Path

    registry = json.loads((Path(__file__).parents[1] / "docs" / "src" / "data" / "leagues.json").read_text("utf-8"))
    prefixes = {lg["prefix"] for sport in registry["sports"] for lg in sport["leagues"]}
    counts = function_count()
    assert prefixes <= set(counts), sorted(prefixes - set(counts))
    assert all(counts[p] > 0 for p in prefixes)


def test_a_stats_family_counts_with_its_league():
    """nbagl_stats is a submodule nbagl imports but does not star-export; its wrappers still count."""
    import sportsdataverse.nbagl.nbagl_stats as stats

    fns = list_functions(league="nbagl")
    assert set(stats.__all__) <= set(fns)
    assert "nbagl_stats_leaguedashplayerstats" in fns


def test_pasted_league_and_search_ignore_outer_whitespace():
    expected = list_functions("cricket", search="cricsheet")
    assert expected
    assert list_functions(" Cricket\n", search=" CRICSHEET ") == expected
    assert function_count(" Cricket\n") == len(list_functions("cricket"))
