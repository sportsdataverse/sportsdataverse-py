"""The reference pages render what a generated wrapper's docstring carries: its ``See Also`` rows (sibling
wrappers linked to their headings, YAML links as external links) and, in a ``league_param`` family, the
``league`` argument as the first parameter row."""

from __future__ import annotations

import posixpath
import re

import pytest

from tools.codegen import generate

# a relative markdown link: ``[text](path.md#anchor)``; external ``https://`` links carry a ``:`` and never match
_RELATIVE_LINK = re.compile(r"\]\(([\w./-]+\.md)#([\w-]+)\)")


def _see_also_sections(text: str) -> list[str]:
    return generate._SEE_ALSO_SECTION.findall(text)


@pytest.mark.xdist_group("codegen_render")
def test_every_rendered_see_also_link_resolves_to_an_existing_anchor(first_render):
    rendered = first_render(generate._render_docs_all)
    ids: dict[str, set[str]] = {}
    links, broken = [], []
    for rel, text in rendered.items():
        if not rel.endswith(".md"):
            continue
        for section in _see_also_sections(text):
            assert ":func:" not in section, rel
            for path, anchor in _RELATIVE_LINK.findall(section):
                target = posixpath.normpath(posixpath.join(posixpath.dirname(rel), path))
                links.append((rel, target, anchor))
                if target not in rendered:
                    broken.append((rel, path, anchor, "no such page"))
                    continue
                if target not in ids:
                    ids[target] = {i for _, i in generate._heading_ids(rendered[target])}
                if anchor not in ids[target]:
                    broken.append((rel, path, anchor, "no such heading"))
    assert broken == []
    # non-vacuous: hundreds of sibling links, some of them across split (family) pages
    assert len(links) > 300
    assert any(posixpath.dirname(rel) != posixpath.dirname(target) for rel, target, _ in links)


def test_see_also_rows_link_a_documented_sibling_and_leave_the_rest_plain():
    rows = generate._see_also_md(
        (("espn_x_team_core", "the same team from Core v2."), ("espn_x_gone", "a ``shadowed`` one.")),
        [{"name": "hoopR", "url": "https://hoopr.sportsdataverse.org", "note": "R\n  sister package"}],
        {"espn_x_team_core": "core"},
    )
    assert rows == [
        {"link": "[`espn_x_team_core`](core.md#espn_x_team_core)", "note": "the same team from Core v2."},
        {"link": "`espn_x_gone`", "note": "a `shadowed` one."},
        {"link": "[hoopR](https://hoopr.sportsdataverse.org)", "note": "R sister package"},
    ]


def test_relink_follows_the_anchor_map_and_never_leaves_a_broken_link():
    block = (
        "## espn_x_team\n\nTeam.\n\n### See Also {#espn_x_team-see-also}\n\n"
        "- [`espn_x_team_core`](core.md#espn_x_team_core) — moved to a family page.\n"
        "- [`espn_x_teams`](site.md#espn_x_teams) — on an unsplit page.\n"
        "- [`espn_x_missing`](core.md#espn_x_missing) — on no page.\n"
        "- [hoopR](https://hoopr.sportsdataverse.org) — external.\n"
    )
    out = {
        # the linking block now sits on a family page of the split ``site`` page
        "x/reference/site/team.md": "# X\n\n" + block,
        "x/reference/site.md": "# X\n\n## espn_x_teams\n\nTeams.\n",
        "x/reference/core.md": "# X — overview\n",
        "x/reference/core/team.md": "# X\n\n## espn_x_team_core\n\nTeam.\n",
    }
    anchor_map = {"/docs/x/reference/core": {"espn_x_team_core": "team"}, "/docs/x/reference/site": {}}
    generate._relink_see_also(out, anchor_map)
    page = out["x/reference/site/team.md"]
    assert "- [`espn_x_team_core`](../core/team.md#espn_x_team_core) — moved to a family page.\n" in page
    assert "- [`espn_x_teams`](../site.md#espn_x_teams) — on an unsplit page.\n" in page
    assert "- `espn_x_missing` — on no page.\n" in page
    assert "- [hoopR](https://hoopr.sportsdataverse.org) — external.\n" in page


def test_a_sibling_on_the_same_unsplit_page_keeps_its_link():
    out = {"x/reference/site.md": "## a\n\n### See Also {#a-see-also}\n\n- [`b`](site.md#b) — b.\n\n## b\n\nB.\n"}
    generate._relink_see_also(out, {})
    assert "- [`b`](site.md#b) — b.\n" in out["x/reference/site.md"]


def test_the_reference_block_lists_see_also_after_the_example():
    md = generate.render_reference_page("nba", "espn_site_v2")
    block = md.split("\n## espn_nba_team\n", 1)[1].split("\n## ", 1)[0]
    assert block.index("### Example {#espn_nba_team-example}") < block.index("### See Also {#espn_nba_team-see-also}")
    assert "- [`espn_nba_team_core`](core.md#espn_nba_team_core) — the same team from Core v2.\n" in block


def test_a_flat_family_lists_its_shared_links_once_at_the_top_of_the_page():
    md = generate.render_reference_page("aba", "aba")
    head, body = md.split("\n## ", 1)
    assert "**See also** (every function on this page):\n\n- [ABA League](https://www.aba-liga.com) — " in head
    assert "[ABA League](" not in body


@pytest.mark.parametrize(("prefix", "fn"), [("soccer", "espn_soccer_scoreboard"), ("golf", "espn_golf_leaderboard")])
def test_a_league_param_wrapper_documents_league_as_its_first_parameter(prefix, fn):
    import importlib

    md = generate.render_reference_page(prefix, "espn_site_v2")
    block = md.split(f"\n## {fn}\n", 1)[1].split("\n## ", 1)[0]
    first_row = next(line for line in block.splitlines() if line.startswith("| `"))
    assert first_row.startswith("| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. ")
    # the row says what the docstring's ``Args`` entry says
    doc = importlib.import_module(f"sportsdataverse.{prefix}").__dict__[fn].__doc__
    arg = re.search(r"^\s+league: (.*)$", doc, re.M).group(1)
    assert first_row.split(" | ")[-1].rstrip(" |") == generate._normalize_rst(arg).replace("|", "\\|")
