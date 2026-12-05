"""What a generated ESPN wrapper's summary line and docstring notes say, league by league.

- A deprecated wrapper's one-line summary leads with the deprecation. The reference index rows, the
  docs index and the llms function listings read only that line, so without the lead a deprecated
  wrapper looked current everywhere but its own page and its docstring's Notes.
- A docstring note scoped to some sports (``{text, sports}``) reaches only those sports' wrappers: the
  soccer-only note on ``season_type_leaders`` used to sit in the cricket, NBA and golf docstrings too.
"""

from __future__ import annotations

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
        assert v.docstring.lstrip().lstrip('"').startswith(_LEAD), (prefix, v.fn_name)  # help()'s first line
        replacement = v.deprecation["replacement"]
        if replacement:
            assert f"use `{replacement}` instead." in v.summary, (prefix, v.fn_name)


def test_a_current_wrapper_summary_does_not_say_deprecated():
    for prefix, v in _views():
        if not v.deprecation:
            assert not v.summary.startswith("Deprecated"), (prefix, v.fn_name)


def test_the_reference_index_row_reads_the_lead():
    page = (generate.ROOT / "docs" / "docs" / "nba" / "reference" / "site.md").read_text(encoding="utf-8")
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
def test_a_malformed_note_is_a_spec_error(note):
    with pytest.raises(spec.SpecError):
        generate._note_for_sport(note, "soccer")
