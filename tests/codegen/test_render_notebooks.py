"""Tutorial pages: the head links the notebook, `--relink` rebuilds it without executing, and a link to a function
that moved to a family page goes to that page."""

from __future__ import annotations

import re
import time
from pathlib import Path

import pytest
import nbformat
import yaml

from tools.codegen import render_notebooks as rn

BODY = "# 🏈 College football\n\nIntro text with [pbp](../cfb/reference/loaders.md#load_cfb_pbp).\n"
NB = "https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/02_cfb_intro.ipynb"
RAW = "https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/02_cfb_intro.ipynb"


def test_tutorial_ids_are_unique_after_docusaurus_strips_number_prefixes():
    sources = {}
    for stem, label, position in rn.TUTORIALS:
        prefix, _, name = stem.partition("_")
        assert prefix.isdigit() and name, stem
        metadata = yaml.safe_load(rn._frontmatter(stem, label, position).split("\n---\n", 1)[0])
        doc_id = metadata.get("id", name)
        assert doc_id not in sources, f"{stem} and {sources[doc_id]} share tutorials/{doc_id}"
        sources[doc_id] = stem

    assert sources["cricket_intro"] == "14_cricket_intro"
    assert sources["cricket_ball_by_ball"] == "37_cricket_intro"


def test_page_head_links_the_notebook_under_the_title():
    page = rn._normalize_md(rn._frontmatter("02_cfb_intro", "CFB", 7) + rn._with_links("02_cfb_intro", BODY))
    assert (
        "custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/02_cfb_intro.ipynb\n"
        in page
    )
    body = page.split("---\n\n", 1)[1]
    assert body.startswith(
        f"# 🏈 College football\n\n> This page is the executed notebook [`02_cfb_intro.ipynb`]({NB}): "
        f"[download it]({RAW}) to run it yourself.\n\nIntro text"
    )


def test_relink_is_idempotent_and_adds_the_links_once():
    page = "---\ntitle: CFB tutorial\nsidebar_label: CFB\nsidebar_position: 7\n---\n\n" + BODY
    once = rn._relink(page, "02_cfb_intro", "CFB", 7)
    assert rn._relink(once, "02_cfb_intro", "CFB", 7) == once
    assert once.count("> This page is the executed notebook") == 1
    assert "Intro text with [pbp](" in once


def test_a_link_to_a_moved_anchor_goes_to_its_family_page(monkeypatch):
    monkeypatch.setattr(rn, "_anchor_map", lambda: {"/docs/cfb/reference/loaders": {"load_cfb_pbp": "pbp"}})
    text = "[a](../cfb/reference/loaders.md#load_cfb_pbp) [b](../cfb/reference/loaders.md#load_cfb_x)"
    assert (
        rn._fix_links(text)
        == "[a](../cfb/reference/loaders/pbp.md#load_cfb_pbp) [b](../cfb/reference/loaders.md#load_cfb_x)"
    )


def test_relinked_pages_follow_the_anchor_map_generate_passes_not_the_committed_file(monkeypatch):
    # generate.py hands over the anchor map of the pages it is writing: a function its splitter just moved
    # (mlb_awards: other.md -> other-2.md) must be followed even before docs/static/anchor-map.json is rewritten
    monkeypatch.setattr(rn, "_anchor_map", lambda: {})
    page = "---\ntitle: MLB tutorial\n---\n\n# MLB\n\n[a](../mlb/reference/mlb_api/other.md#mlb_awards)\n"
    out = rn._relink(page, "09_mlb_intro", "MLB", 9, {"/docs/mlb/reference/mlb_api": {"mlb_awards": "other-2"}})
    assert "](../mlb/reference/mlb_api/other-2.md#mlb_awards)" in out
    pages = rn.relinked_pages({})
    assert pages and all(k.startswith("tutorials/") and k.endswith(".md") for k in pages)


def test_a_cell_with_an_image_renders_once_per_output(tmp_path, monkeypatch):
    """MarkdownExporter enables ExtractOutputPreprocessor itself; listing it again ran it twice and
    the second pass raised on the first image (notebook 16's EuroLeague shot chart, 2026-10-26)."""
    png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="
    out = nbformat.v4.new_output("display_data", data={"image/png": png, "text/plain": "<Figure>"})
    nb = nbformat.v4.new_notebook(cells=[nbformat.v4.new_code_cell("plt.show()", outputs=[out])])
    monkeypatch.setattr(rn, "OUT_DIR", tmp_path)
    body = rn._to_markdown(nb, "16_demo")
    assert "16_demo_files/16_demo_0_0.png" in body
    assert (tmp_path / "16_demo_files" / "16_demo_0_0.png").exists()


def test_skip_lines_lose_the_repeated_class_and_the_html_body():
    """The published pages printed `NoDataError: NoDataError: ...` and Torvik's whole 403 error page."""
    dup = "    ⏭️  IPL calendar: NoDataError: NoDataError: No data found for https://x.test/a"
    html = '    ⏭️  ratings: AssetFetchError: x.test answered HTTP 403: <!DOCTYPE HTML PUBLIC "-//W3C"> <HTML>'
    long = "    ⏭️  thing: AssetFetchError: " + "word " * 60
    page = "\n".join([dup, html, long, "    NoDataError: NoDataError: kept, not a skip line"])
    out = rn._tidy_skips(page).split("\n")
    assert out[0] == "    ⏭️  IPL calendar: NoDataError: No data found for https://x.test/a"
    assert out[1] == "    ⏭️  ratings: AssetFetchError: x.test answered HTTP 403"
    assert len(out[2]) <= rn._SKIP_MAX and out[2].endswith("…")
    assert out[3] == "    NoDataError: NoDataError: kept, not a skip line"
    assert rn._tidy_skips("\n".join(out)) == "\n".join(out)  # idempotent, so --relink can run it every time


def test_the_page_description_is_the_notebooks_first_paragraph(tmp_path, monkeypatch):
    """Docusaurus took the notebook-links line as the description and read `04_nba_intro` as emphasis."""
    import json

    src = "# \U0001f3c0 NBA\n\nPull **NBA** teams and [box scores](https://x.test) with `sportsdataverse` \U0001f389\n\nMore."
    nb = {"cells": [{"cell_type": "markdown", "source": [src]}]}
    (tmp_path / "04_nba_intro.ipynb").write_text(json.dumps(nb), encoding="utf-8")
    monkeypatch.setattr(rn, "NB_DIR", tmp_path)
    head = rn._frontmatter("04_nba_intro", "NBA", 2)
    assert 'description: "Pull NBA teams and box scores with sportsdataverse"\n' in head
    assert rn._description("missing_notebook") is None
    assert rn._plain("[`sdvplot`](https://x.test) draws **logos**") == "sdvplot draws logos"  # code inside a link
    assert rn._plain("**[`x`](https://x.test)** and `y`") == "x and y"  # code in a link in bold
    assert "description" not in rn._frontmatter("missing_notebook", "X", 1)


def test_a_rerender_drops_the_figures_a_renumbered_cell_left_behind(tmp_path, monkeypatch):
    """Cells that move change figure numbers; the old file must not stay in `<stem>_files/`."""
    stale = tmp_path / "16_demo_files" / "16_demo_9_9.png"
    stale.parent.mkdir()
    stale.write_bytes(b"old")
    monkeypatch.setattr(rn, "OUT_DIR", tmp_path)
    rn._to_markdown(nbformat.v4.new_notebook(cells=[nbformat.v4.new_code_cell("1")]), "16_demo")
    assert not stale.exists()


def _executed(*outputs):
    cells = [nbformat.v4.new_markdown_cell("text")]
    for out in outputs:
        cell = nbformat.v4.new_code_cell("x")
        cell.outputs = [out]
        cells.append(cell)
    return nbformat.v4.new_notebook(cells=cells)


def test_a_cell_that_shows_an_empty_table_is_a_problem():
    """A green render used to publish `shape: (0, 5)`: a wrong column name or an off-season default, unnoticed."""
    full = nbformat.v4.new_output("execute_result", {"text/plain": "shape: (10, 2)\n..."})
    empty = nbformat.v4.new_output("execute_result", {"text/plain": "shape: (0, 5)\n..."})
    printed = nbformat.v4.new_output("stream", text="games\nshape: (0, 0)\n")
    assert rn._cell_problems(_executed(full)) == []
    assert rn._cell_problems(_executed(full, empty, printed)) == [
        "cell 2: shows an empty table",
        "cell 3: shows an empty table",
    ]


def test_charts_are_drawn_at_the_same_size_on_every_machine(tmp_path, monkeypatch):
    # The weekly runner drew at matplotlib's default 100 dots an inch and halved charts published at 200.
    pytest.importorskip("nbclient")  # notebook tooling is 3.11+ only
    pytest.importorskip("ipykernel")
    host = tmp_path / "matplotlibrc"
    host.write_text("figure.dpi: 50\n", encoding="utf-8")
    monkeypatch.setenv("MATPLOTLIBRC", str(host))
    source = "import matplotlib.pyplot as plt\nplt.figure().dpi"
    nb = nbformat.v4.new_notebook(cells=[nbformat.v4.new_code_cell(source)])
    rn._execute(nb)
    shown = [o["data"]["text/plain"] for o in nb.cells[0].outputs if o.output_type == "execute_result"]
    assert float(shown[0]) == 200


def test_every_failing_cell_is_named_not_only_the_first():
    first = nbformat.v4.new_output("error", ename="KeyError", evalue="'a'", traceback=[])
    second = nbformat.v4.new_output("error", ename="AssetFetchError", evalue="x: HTTP 503", traceback=[])
    assert rn._cell_problems(_executed(first, second)) == [
        "cell 1: KeyError: 'a'",
        "cell 2: AssetFetchError: x: HTTP 503",
    ]


def _stub_render(monkeypatch, tmp_path, execute):
    """`main()` over two real notebooks, with the kernel replaced and the pages written to a scratch folder."""
    monkeypatch.setattr(rn, "TUTORIALS", rn.TUTORIALS[:2])
    monkeypatch.setattr(rn, "OUT_DIR", tmp_path)
    monkeypatch.setattr(rn, "_execute", execute)
    monkeypatch.setenv("JUPYTER_CONFIG_DIR", str(tmp_path))  # main() replaces it: put it back afterwards
    monkeypatch.setattr("sys.argv", ["render_notebooks.py"])
    return [stem for stem, _label, _position in rn.TUTORIALS]


def test_a_notebook_that_failed_gets_one_more_try_after_the_others(tmp_path, monkeypatch, capsys):
    """2026-12-28: one stalled request timed out a soccer cell and failed the week's whole refresh."""
    calls = []

    def flaky(nb, run_ends):
        calls.append(nb)
        if len(calls) == 1:
            raise TimeoutError("A cell timed out while it was being executed, after 180 seconds.")

    first, second = _stub_render(monkeypatch, tmp_path, flaky)
    assert rn.main() == 0
    assert len(calls) == 3  # both notebooks, then the first again
    assert (tmp_path / f"{first}.md").exists() and (tmp_path / f"{second}.md").exists()
    out = capsys.readouterr()
    assert f"Second try: {first}\n" in out.out
    assert f"EXECUTION FAILED for {first}: TimeoutError" in out.err  # the first failure stays in the log


def test_a_notebook_that_fails_twice_fails_the_run_and_keeps_its_page(tmp_path, monkeypatch, capsys):
    calls = []

    def broken(nb, run_ends):
        calls.append(nb)
        raise rn.NotebookCellError("cell 1: KeyError: 'a'")

    stems = _stub_render(monkeypatch, tmp_path, broken)
    (tmp_path / f"{stems[0]}.md").write_text("published page", encoding="utf-8")
    assert rn.main() == 1
    assert len(calls) == 4  # two notebooks, two tries each, no third
    assert (tmp_path / f"{stems[0]}.md").read_text(encoding="utf-8") == "published page"
    assert f"FAILED (2): {', '.join(stems)}" in capsys.readouterr().err


def _sleeping_notebook(*seconds):
    return nbformat.v4.new_notebook(cells=[nbformat.v4.new_code_cell(f"import time; time.sleep({s})") for s in seconds])


def test_many_slow_cells_stop_at_the_notebook_limit(monkeypatch):
    """Each cell stays under its own limit, so only a limit on the whole notebook ends this one."""
    pytest.importorskip("nbclient")  # notebook tooling is 3.11+ only
    pytest.importorskip("ipykernel")
    monkeypatch.setattr(rn, "NOTEBOOK_LIMIT", 6)
    nb = _sleeping_notebook(*[2] * 10)
    # TimeoutError: CellTimeoutError (cut off inside a cell) is one too
    with pytest.raises(TimeoutError):
        rn._execute(nb)
    assert nb.cells[-1].execution_count is None


def test_a_slow_cell_that_answers_in_the_end_does_not_stop_the_notebook(monkeypatch):
    pytest.importorskip("nbclient")
    pytest.importorskip("ipykernel")
    monkeypatch.setattr(rn, "NOTEBOOK_LIMIT", 60)
    nb = _sleeping_notebook(3, 0)
    rn._execute(nb)
    assert nb.cells[-1].execution_count == 2


def test_the_end_of_the_run_stops_a_notebook_that_has_started():
    """A second try that starts just before the end must not run past it."""
    pytest.importorskip("nbclient")
    pytest.importorskip("ipykernel")
    nb = _sleeping_notebook(120)
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        rn._execute(nb, started + 5)
    assert time.monotonic() - started < 60


def test_nothing_starts_once_the_run_is_out_of_time(tmp_path, monkeypatch, capsys):
    """A wide outage must not run the job into its time limit, which would lose the pages that did render."""
    pytest.importorskip("nbclient")
    stems = _stub_render(monkeypatch, tmp_path, rn._execute)
    monkeypatch.setattr(rn, "RUN_LIMIT", -1)
    monkeypatch.setattr("nbclient.NotebookClient.execute", lambda *a, **k: pytest.fail("a kernel was started"))
    assert rn.main() == 1
    err = capsys.readouterr().err
    assert err.count("TimeoutError: not started") == 4  # both notebooks, both tries
    assert f"FAILED (2): {', '.join(stems)}" in err


def _tutorial_routes(directory):
    routes = {}
    for page in sorted(directory.glob("*.md")):
        body = page.read_text(encoding="utf-8")
        metadata = yaml.safe_load(body.split("\n---\n", 1)[0])
        if not metadata or "custom_edit_url" not in metadata:
            continue
        doc_id = metadata.get("id", re.sub(r"^\d+[_-]", "", page.stem))
        slug = metadata.get("slug", doc_id)
        route = slug if slug.startswith("/") else f"/tutorials/{slug}"
        route = route.rstrip("/")
        assert route not in routes, f"Duplicate route {route} in {page.name} and {routes.get(route)}"
        routes[route] = page.stem
    return routes


def test_published_tutorial_routes_and_notebooks():
    directory = Path(__file__).resolve().parents[2] / "docs/docs/tutorials"
    routes = _tutorial_routes(directory)
    base = NB.rsplit("/", 1)[0] + "/"
    assert routes["/tutorials/cricket_intro"] == "14_cricket_intro"
    assert routes["/tutorials/cricket_ball_by_ball"] == "37_cricket_intro"
    for stem, _, _ in rn.TUTORIALS:
        assert stem in routes.values()
        assert (rn.NB_DIR / f"{stem}.ipynb").is_file()
        body = (directory / f"{stem}.md").read_text(encoding="utf-8")
        assert f"custom_edit_url: {base.replace('/blob/', '/edit/')}{stem}.ipynb" in body
        assert f"]({base}{stem}.ipynb)" in body
        for sibling in re.findall(r"\]\((\d+_[a-z0-9_]+)\.md(?:#[^)]*)?\)", body):
            assert sibling in routes.values(), f"{stem} links to missing {sibling}"


def test_duplicate_route_even_with_distinct_ids(tmp_path):
    for n in (14, 37):
        (tmp_path / f"{n}_cricket.md").write_text(
            f"---\nid: cricket_{n}\ncustom_edit_url: notebook\nslug: cricket_intro\n---\n"
        )
    with pytest.raises(AssertionError, match="Duplicate route /tutorials/cricket_intro"):
        _tutorial_routes(tmp_path)


@pytest.mark.parametrize("version", ["0.0.74", "0.0.75"])
@pytest.mark.parametrize(
    "league, tutorial, function",
    [("cfb", "02_cfb_intro", "espn_cfb_play_participants"), ("pwhl", "10_pwhl_intro", "pwhl_pbp")],
)
def test_archived_live_recipes_link_to_single_game_functions(version, league, tutorial, function):
    root = Path(__file__).resolve().parents[2] / "docs/versioned_docs" / f"version-{version}"
    body = (root / "tutorials" / f"{tutorial}.md").read_text(encoding="utf-8")
    target = f"{league}/reference/additional.md"
    links = re.findall(rf"\[`{function}`\]\(([^)]+)\)", body)
    assert links and set(links) == {f"../{target}#{function}"}
    reference = (root / target).read_text(encoding="utf-8")
    assert any(
        line.startswith(f"### `{function}(game_id") and line.endswith(f"{{#{function}}}")
        for line in reference.splitlines()
    )
