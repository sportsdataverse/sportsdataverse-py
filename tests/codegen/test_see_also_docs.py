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


def _documented_func_rows(rendered: dict[str, str]) -> int:
    """``:func:`` ``See Also`` rows in the generated wrapper docstrings, counting only wrappers a reference page
    documents (a ``## <name>`` heading): the rows the pages must render, read from the shipped modules rather
    than from the renderer under test."""
    documented = {m for text in rendered.values() for m in re.findall(r"(?m)^## (\w+)$", text)}
    rows = 0
    for path in sorted((generate.ROOT / "sportsdataverse").rglob("*_espn_ext.py")):
        source = path.read_text(encoding="utf-8")
        # the docstring must open right after the signature (no ``\ndef`` in between), so a function with no
        # docstring never borrows the next one's
        for name, doc in re.findall(r'(?ms)^def (\w+)\((?:(?!\ndef ).)*?\)[^\n]*:\n    """(.*?)"""', source):
            if name in documented and "See Also:" in doc:
                rows += len(re.findall(r"(?m)^\s*\* :func:`", doc.split("See Also:", 1)[1]))
    return rows


@pytest.mark.xdist_group("codegen_render")
def test_every_rendered_see_also_link_resolves_to_an_existing_anchor(first_render):
    rendered = first_render(generate._render_docs_all)
    ids: dict[str, set[str]] = {}
    links, broken, plain = [], [], []
    for rel, text in rendered.items():
        if not rel.endswith(".md"):
            continue
        for section in _see_also_sections(text):
            assert ":func:" not in section, rel
            # a sibling the relink could not place falls back to plain code: none may, or a broken anchor-map
            # lookup (every link silently unlinked) would still pass the resolution check below
            plain += [(rel, line) for line in section.splitlines() if re.match(r"^- `\w+` ", line)]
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
    assert plain == []
    # every sibling row the docstrings carry is a link, and some cross between split (family) pages
    expected = _documented_func_rows(rendered)
    assert expected > 300
    assert len(links) == expected
    assert any(posixpath.dirname(rel) != posixpath.dirname(target) for rel, target, _ in links)

    # a flat family's shared list: every link absolute (each family page holds a copy one directory deeper, where
    # a relative link would break), and every family page of a split overview carries the overview's list verbatim
    shared = {rel: m.group(0) for rel, text in rendered.items() if (m := generate._SHARED_SEE_ALSO.search(text))}
    relative = [(rel, ln) for rel, block in shared.items() for ln in block.splitlines()[2:] if "](https://" not in ln]
    assert relative == []
    family_pages = [
        rel
        for rel in rendered
        if rel.endswith(".md") and "/reference/" in rel and f"{posixpath.dirname(rel)}.md" in rendered
    ]
    assert [rel for rel in family_pages if shared.get(rel) != shared.get(f"{posixpath.dirname(rel)}.md")] == []
    # non-vacuous: split overviews with a shared list, and family pages carrying it
    assert sum(1 for rel in family_pages if rel in shared) > 100


def test_the_client_strips_the_same_sub_heading_suffixes_the_anchor_map_leaves_out():
    script = (generate.ROOT / "docs" / "src" / "clientModules" / "anchorForward.ts").read_text(encoding="utf-8")
    client = re.findall(r"id\.replace\(/-\(([a-z|-]+)\)\$/", script)
    # one suffix list, and no second ``id.replace`` stripping something the generator does not know about
    assert len(client) == 1
    assert len(re.findall(r"id\.replace\(", script)) == 1
    server = re.fullmatch(r"-\(([a-z|-]+)\)\$", generate._SUB_HEADING_SUFFIX.pattern)
    assert server is not None
    assert set(client[0].split("|")) == set(server.group(1).split("|"))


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
    assert f"{generate._SHARED_SEE_ALSO_HEADER}\n\n- [ABA League](https://www.aba-liga.com) — " in head
    assert "[ABA League](" not in body


def test_a_split_flat_page_repeats_the_shared_links_on_every_family_page():
    shared = f"{generate._SHARED_SEE_ALSO_HEADER}\n\n- [Site](https://example.org) — the site.\n"
    blocks = "".join(f"## x_api_{n}\n\n{n} does one thing.\n\n{'x' * 40_000}\n\n" for n in ("season_a", "event_b"))
    page = (
        "---\ntitle: X — Some API\nsidebar_label: Some API\nsidebar_position: 10\n---\n"
        f"# X — Some API\n\n`sportsdataverse.x` — 2 endpoints.\n\n{shared}\n{blocks}"
    )
    overview, pages, _ = generate._family_pages("x/reference/some_api.md", page, "x")
    assert shared in overview
    assert pages and all(f"\n\n{shared}\n## x_api_" in text for text in pages.values())


def test_a_page_without_shared_links_gets_none_on_its_family_pages():
    blocks = "".join(f"## x_api_{n}\n\n{n} does one thing.\n\n{'x' * 40_000}\n\n" for n in ("season_a", "event_b"))
    page = "---\ntitle: X — Some API\nsidebar_label: Some API\n---\n# X — Some API\n\nIntro.\n\n" + blocks
    _, pages, _ = generate._family_pages("x/reference/some_api.md", page, "x")
    assert not any("See also" in text for text in pages.values())


@pytest.mark.parametrize(
    ("prefix", "fn"),
    [
        ("soccer", "espn_soccer_scoreboard"),
        ("golf", "espn_golf_leaderboard"),
        ("tennis", "espn_tennis_tourschedule"),
        ("racing", "espn_racing_standings"),
    ],
)
def test_a_league_param_wrapper_documents_league_as_its_first_parameter(prefix, fn):
    import importlib

    md = generate.render_reference_page(prefix, "espn_site_v2")
    block = md.split(f"\n## {fn}\n", 1)[1].split("\n## ", 1)[0]
    first_row = next(line for line in block.splitlines() if line.startswith("| `"))
    assert first_row.startswith("| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `")
    # the row says what the docstring's ``Args`` entry says, its example slug (a repr there) as code
    doc = importlib.import_module(f"sportsdataverse.{prefix}").__dict__[fn].__doc__
    arg = re.search(r"^\s+league: (.*)$", doc, re.M).group(1)
    as_code = re.sub(r"^ESPN league slug, e\.g\. '([^']+)'", r"ESPN league slug, e.g. `\1`", arg)
    assert as_code != arg
    assert first_row.split(" | ")[-1].rstrip(" |") == generate._normalize_rst(as_code).replace("|", "\\|")


def test_no_codegen_source_names_the_retired_docs_host():
    # the docs site is py.sportsdataverse.org (build_docs_index.DOCS_URL); a generator still writing the old
    # sportsdataverse-py host would revert the endpoint YAML it emits on its next run
    stale = [
        p.relative_to(generate.ROOT).as_posix()
        for p in (generate.ROOT / "tools" / "codegen").rglob("*")
        if p.is_file()
        and p.suffix in {".py", ".yaml", ".jinja", ".json"}
        and "sportsdataverse-py.sportsdataverse.org" in p.read_text(encoding="utf-8", errors="replace")
    ]
    assert stale == []


def test_the_stats_sibling_url_is_the_docs_site_and_the_siblings_anchor():
    from tools.codegen import build_docs_index, gen_nba_stats

    assert gen_nba_stats._DOCS_URL == build_docs_index.DOCS_URL
    see_also = gen_nba_stats._docstring_extras("drafthistory", "nba_stats", {})["see_also"]
    assert see_also[0]["url"] == f"{build_docs_index.DOCS_URL}wnba/reference/wnba_stats#wnba_stats_drafthistory"
