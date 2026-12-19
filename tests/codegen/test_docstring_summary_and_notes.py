"""What a generated ESPN wrapper's summary line and docstring notes say, league by league.

- A deprecated wrapper's one-line summary leads with the deprecation. The reference index rows, the
  docs index and the llms function listings read only that line, so without the lead a deprecated
  wrapper looked current everywhere but its own page and its docstring's Notes.
- A docstring note scoped to some sports (``{text, sports}``) reaches only those sports' wrappers: the
  soccer-only note on ``season_type_leaders`` used to sit in the cricket, NBA and golf docstrings too.
"""

from __future__ import annotations

import dataclasses

import pytest

from tools.codegen import generate, spec

_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_APIS = [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", _PARAMS) for a in generate.ESPN_APIS]
_VIEWS = {lg.prefix: generate._espn_league_views(lg, _APIS, _CFG.hosts) for lg in _CFG.leagues}
_SPORT = {lg.prefix: lg.sport for lg in _CFG.leagues}
_LEAD = f"Deprecated, removed in {generate.LOADER_DEPRECATION_REMOVED_IN}"
_SOCCER_NOTE = "Soccer publishes its season leaders under season type 1"


def _views():
    for prefix, views in _VIEWS.items():
        for v in views:
            yield prefix, v


def test_every_deprecated_wrapper_summary_leads_with_the_deprecation():
    deprecated = [(p, v) for p, v in _views() if v.deprecation]
    assert len(deprecated) > 100  # endpoint-level and league-level deprecations across every league
    for prefix, v in deprecated:
        assert v.summary.startswith(_LEAD), (prefix, v.fn_name, v.summary)
        assert v.summary.count("Deprecated") == 1, (prefix, v.fn_name, v.summary)  # no YAML prefix doubling it
        assert v.docstring.lstrip().lstrip('"').startswith(_LEAD), (prefix, v.fn_name)  # help()'s first line
        replacement = v.deprecation["replacement"]
        if replacement:
            assert f"use `{replacement}` instead." in v.summary, (prefix, v.fn_name)


def test_a_current_wrapper_summary_does_not_say_deprecated():
    for prefix, v in _views():
        if not v.deprecation:
            assert not v.summary.startswith("Deprecated"), (prefix, v.fn_name)


def test_the_reference_index_row_reads_the_lead():
    page = generate.render_reference_page("nba", "espn_site_v2")
    block = page.split("## espn_nba_team_record\n", 1)[1].split("\n## ", 1)[0]
    assert generate._summary_line("## espn_nba_team_record\n" + block).startswith(
        f"{_LEAD}; use `espn_nba_team` instead."
    )


def test_the_soccer_leaders_note_reaches_only_soccer():
    with_note = {p for p, v in _views() if v.short == "season_type_leaders" and _SOCCER_NOTE in v.docstring}
    with_wrapper = {p for p, v in _views() if v.short == "season_type_leaders"}
    assert with_note == {p for p in with_wrapper if _SPORT[p] == "soccer"}
    assert with_note and with_wrapper - with_note  # some soccer leagues have it, some other sports don't


@pytest.mark.parametrize(
    ("note", "sport", "shown"),
    [
        ("plain", "cricket", "plain"),
        ({"text": "only soccer", "sports": ["soccer"]}, "soccer", "only soccer"),
        ({"text": "only soccer", "sports": ["soccer"]}, "cricket", None),
        ({"text": "two", "sports": ["soccer", "football"]}, "football", "two"),
    ],
)
def test_note_for_sport(note, sport, shown):
    assert generate._note_for_sport(note, sport) == shown


@pytest.mark.parametrize(
    "note",
    [
        {"text": "no sports"},
        {"text": "empty", "sports": []},
        {"text": " ", "sports": ["soccer"]},
        {"text": "a string, not a list", "sports": "soccer"},
        {"text": "typo", "sport": ["soccer"]},
        {"text": "extra key", "sports": ["soccer"], "leagues": ["eng.1"]},
        42,
    ],
)
def test_a_malformed_note_is_refused_at_load(note):
    with pytest.raises(spec.SpecError, match="a docstring note must be"):
        spec._docstring({"notes": [note]}, "x.yaml y", scoped_notes=True)


def test_a_flat_family_takes_string_notes_only():
    note = {"text": "only soccer", "sports": ["soccer"]}
    assert spec._docstring({"notes": ["plain"]}, "x.yaml", scoped_notes=False) == {"notes": ["plain"]}
    with pytest.raises(spec.SpecError, match="a flat family has no sports"):
        spec._docstring({"notes": [note]}, "x.yaml", scoped_notes=False)


@pytest.mark.parametrize("key", ["summary_lead", "_family_opted_in"])
def test_the_yaml_cannot_set_a_key_of_the_generators_own(key):
    with pytest.raises(spec.SpecError, match=f"docstring.{key} is set by the generator"):
        spec._docstring({key: "Deprecated."}, "x.yaml y", scoped_notes=True)


def test_a_note_for_a_sport_no_league_has_is_refused():
    with pytest.raises(spec.SpecError, match="socer"):
        generate._note_for_sport({"text": "typo", "sports": ["socer"]}, "soccer")


def test_a_blank_summary_reads_as_the_humanized_short():
    ep = next(ep for api in _APIS for ep in api.endpoints)
    blank = dataclasses.replace(ep, summary="", short="team_depth_chart")
    assert generate.endpoint_spec_summary(blank) == "Team depth chart."


@pytest.mark.parametrize(
    ("short", "text"),
    [
        ("season_qbr_week", "Season QBR week"),
        ("fpi", "FPI"),
        ("team_depthcharts", "Team depth charts"),
        ("season_powerindex", "Season power index"),
        ("event_scoringplays", "Event scoring plays"),
        ("boxscoreadvancedv3", "Box score advanced v3"),
    ],
)
def test_a_humanized_short_spells_acronyms_and_compounds(short, text):
    assert generate._humanize_slug(short) == text


def test_a_replacement_in_another_family_is_named_with_it():
    from tools.codegen import build_docs_index

    eps = [ep for api in _APIS for ep in api.endpoints]
    dep = next(ep for ep in eps if ep.deprecated.get("replacement") == "season_type_leaders")
    row = build_docs_index.endpoint_row("espn_site_v2", "/p", dep, "w", "", "", {"season_type_leaders": "espn_core_v2"})
    assert "; use the espn_core_v2 ``season_type_leaders`` endpoint instead." in row[3]


def test_the_docs_index_endpoint_row_leads_with_the_deprecation():
    from tools.codegen import build_docs_index

    eps = [ep for api in _APIS for ep in api.endpoints]
    dep = next(ep for ep in eps if ep.deprecated.get("replacement"))
    row = build_docs_index.endpoint_row("espn_site_v2", "/p", dep, "w", "", "")
    assert row[3].startswith(f"{_LEAD}; use the ``{dep.deprecated['replacement']}`` endpoint instead. ")
    assert row[3].count("Deprecated") == 1
    current = next(ep for ep in eps if not ep.deprecated and ep.summary)
    assert build_docs_index.endpoint_row("espn_site_v2", "/p", current, "w", "", "")[
        3
    ] == generate.endpoint_spec_summary(current)
