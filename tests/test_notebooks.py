"""Notebook hygiene: no hidden failures, no stale version text, real coverage."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.guard

ROOT = Path(__file__).resolve().parents[1]
NB_DIR = ROOT / "examples" / "notebooks"
NOTEBOOKS = sorted(NB_DIR.glob("*.ipynb"))
CRON = ROOT / ".github" / "workflows" / "tutorials-refresh.yml"
DOCS = ROOT / "docs" / "docs"

# Families that had no notebook cell at all (exploration notes, "Missing coverage").
_REQUIRED_CELLS = {
    "01_quickstart": ["rolling_windows", "metric_curves", "sportsdataverse.registry"],
    "03_nfl_intro": ["nflpro", "pff_api", "shield"],
    "04_nba_intro": ["nba_officiating"],
    "05_wbb_intro": ["bart_wbb"],
    "06_mbb_intro": ["torvik", "kenpom"],
    "08_wnba_intro": ["wnba_game_officials"],
    "11_junior_hockey_intro": ["echl", "sphl", "ushl", "bchl", "mjhl"],
}


def _src(path: Path) -> str:
    doc = json.loads(path.read_text(encoding="utf-8"))
    return "\n".join("".join(c["source"]) for c in doc["cells"])


def test_every_notebook_is_rendered():
    """Each notebook has a tutorial-page entry in render_notebooks.TUTORIALS, and each entry a notebook."""
    from tools.codegen.render_notebooks import TUTORIALS

    assert {p.stem for p in NOTEBOOKS} == {stem for stem, _label, _pos in TUTORIALS}


#: Ways a tutorial used to hide a wrong column name or a failed fetch behind a page that looked fine.
_HIDES_FAILURES = {
    r"\bif (\w+) in [\w\[\]\"'.]+\.columns\b": "a wrong column name silently drops the column",
    r"\bdef safe\b": "a failed fetch becomes a line of text",
    r"\bexcept\b": "a failed cell must stop the refresh job",
    r"\belse \(?[\"'][^\"']*(unavailable|no data|not available)": "an empty answer becomes a line of text",
}


def _code(path: Path) -> str:
    """The code cells only: prose may name these patterns."""
    doc = json.loads(path.read_text(encoding="utf-8"))
    return "\n".join("".join(c["source"]) for c in doc["cells"] if c["cell_type"] == "code")


@pytest.mark.parametrize("nb", NOTEBOOKS, ids=lambda p: p.stem)
def test_no_cell_hides_a_failure(nb):
    """A tutorial selects real columns and lets a failure raise, so the refresh job can name the cell."""
    code = _code(nb)
    hidden = {why for pattern, why in _HIDES_FAILURES.items() if re.search(pattern, code)}
    assert not hidden, f"{nb.stem}: {sorted(hidden)}"


@pytest.mark.parametrize(
    "line",
    [
        "df.select([c for c in cols if c in df.columns])",
        "def safe(label, thunk):",
        "except (NoDataError, AssetFetchError) as e:",
        'df if df.height else "standings unavailable"',
    ],
)
def test_the_failure_patterns_catch_the_old_cells(line):
    assert any(re.search(pattern, line) for pattern in _HIDES_FAILURES)


@pytest.mark.parametrize("nb", NOTEBOOKS, ids=lambda p: p.stem)
def test_no_stale_version_text(nb):
    assert "New in 0.0.72" not in _src(nb)


@pytest.mark.parametrize("nb", NOTEBOOKS, ids=lambda p: p.stem)
def test_no_redundant_return_parsed_true(nb):
    assert "return_parsed=True" not in _src(nb), "return_parsed=True is the default"


@pytest.mark.parametrize("nb", NOTEBOOKS, ids=lambda p: p.stem)
def test_no_committed_outputs(nb):
    doc = json.loads(nb.read_text(encoding="utf-8"))
    assert all(not c.get("outputs") for c in doc["cells"])


@pytest.mark.parametrize("stem,needles", sorted(_REQUIRED_CELLS.items()))
def test_notebook_covers_the_missing_families(stem, needles):
    src = _src(NB_DIR / f"{stem}.ipynb")
    missing = [n for n in needles if n not in src]
    assert not missing, f"{stem}.ipynb does not cover: {missing}"


def test_a_stalled_site_is_named_before_the_cell_limit():
    """The retries must run out inside one cell, or the log says only that the cell timed out."""
    import yaml

    from sportsdataverse import dl_utils
    from tools.codegen import render_notebooks as rn

    (render,) = [
        step
        for job in yaml.safe_load(CRON.read_bytes())["jobs"].values()
        for step in job["steps"]
        if step.get("id") == "render"
    ]
    tries = int(render["env"]["SDV_PY_HTTP_RETRIES"]) + 1
    timeout = int(render["env"].get("SDV_PY_HTTP_TIMEOUT", dl_utils._DEFAULT_TIMEOUT))
    assert tries * timeout < rn.CELL_TIMEOUT


def test_the_run_ends_before_the_job_does():
    """The job's limit cancels the steps that upload the pages, so the renderer has to stop well before it."""
    import yaml

    from tools.codegen import render_notebooks as rn

    (job,) = [
        job
        for job in yaml.safe_load(CRON.read_bytes())["jobs"].values()
        if any(step.get("id") == "render" for step in job["steps"])
    ]
    assert rn.CELL_TIMEOUT < rn.NOTEBOOK_LIMIT < rn.RUN_LIMIT <= (job["timeout-minutes"] - 8) * 60


def test_cron_states_no_notebook_count():
    """The render step globs every notebook, so a count in the workflow is prose that goes stale on the next notebook."""
    stated = re.findall(r"\b\d+ live notebooks?\b", CRON.read_text(encoding="utf-8"))
    assert not stated, f"{CRON.name} hard-codes a notebook count ({stated}); there are {len(NOTEBOOKS)}"


@pytest.mark.parametrize("nb", NOTEBOOKS, ids=lambda p: p.stem)
def test_every_reference_link_resolves(nb):
    """A notebook link must point at a page that exists.

    `render_notebooks.py` expands a `reference/<page>.md#fn` link to its family page via
    `docs/static/anchor-map.json`, so the page form is what a notebook should carry -- but
    the league prefix has to be real. 14 links in notebook 15 pointed at `football/`,
    `hockey/` and `baseball/` groupings the docs tree has never used.
    """
    broken = []
    for lg, page in re.findall(r"\]\(\.\./([a-z0-9_]+)/reference/([a-z0-9_-]+)\.md#", _src(nb)):
        if not (DOCS / lg / "reference" / f"{page}.md").exists():
            broken.append(f"../{lg}/reference/{page}.md")
    assert not broken, f"{nb.stem} links to pages that do not exist: {sorted(set(broken))}"


_TUTORIAL_LINK = re.compile(r"\]\((?:\.\.?/)?(?:tutorials/)?(\d\d_[A-Za-z0-9_]+)\.(?:md|ipynb)[#)\s]")


@pytest.mark.parametrize(
    "target", ["99_x.md", "./99_x.md", "../99_x.md", "../tutorials/99_x.ipynb", "99_x.md#part", '99_x.md "title"']
)
def test_the_tutorial_link_pattern_reads_every_link_form(target):
    assert _TUTORIAL_LINK.findall(f"[text]({target})") == ["99_x"]


@pytest.mark.parametrize("nb", NOTEBOOKS, ids=lambda p: p.stem)
def test_every_link_to_another_tutorial_resolves(nb):
    """`09_mlb_intro` shipped links to `19_more_sources.md` and `22_player_career_card.md`, which never existed."""
    stems = {p.stem for p in NOTEBOOKS}
    broken = sorted(set(_TUTORIAL_LINK.findall(_src(nb))) - stems)
    assert not broken, f"{nb.stem} links to tutorials that do not exist: {broken}"


@pytest.mark.parametrize(
    "nb",
    NOTEBOOKS,
    ids=lambda p: p.stem,
)
def test_every_page_form_link_names_the_page_that_documents_it(nb):
    """A page that exists is not enough: the function must be documented on it.

    `reference/<page>.md#fn` is right when `fn` is in that page's family map (the relinker expands it)
    or is a heading on the page itself. `06_mbb_intro` sent `espn_mbb_conferences` and
    `espn_mbb_team_schedule` to `additional.md`; they live on `site.md`, and the relinker cannot heal that.
    """
    from tools.codegen import generate

    families = json.loads((ROOT / "docs" / "static" / "anchor-map.json").read_text(encoding="utf-8"))
    rendered = DOCS / "tutorials" / f"{nb.stem}.md"
    bodies = [_src(nb)] + ([rendered.read_text(encoding="utf-8")] if rendered.exists() else [])
    wrong = []
    for body in bodies:
        for lg, page, anchor in re.findall(
            r"\]\(\.\./([a-z0-9_]+)/reference/([a-z0-9_-]+)\.md#([A-Za-z0-9_-]+)\)", body
        ):
            target = DOCS / lg / "reference" / f"{page}.md"
            if anchor in families.get(f"/docs/{lg}/reference/{page}", {}) or not target.exists():
                continue  # a family link the relinker expands; a missing page is the test above's
            if anchor not in {i for _off, i in generate._heading_ids(target.read_text(encoding="utf-8"))}:
                wrong.append(f"../{lg}/reference/{page}.md#{anchor}")
    assert not wrong, f"{nb.stem} links to pages that do not document the function: {sorted(set(wrong))}"


def test_rendered_tutorials_have_no_broken_family_links():
    """The committed tutorial pages must match the CURRENT family slugs.

    They are rendered by `render_notebooks.py`, not by `_render_docs_all`, so
    `generate.py --check` does not cover them: renaming an autodoc family silently
    strands every tutorial deep link until the notebooks are re-rendered.
    """
    from tools.codegen import generate

    broken = []
    for page in sorted((DOCS / "tutorials").glob("*.md")):
        body = page.read_text(encoding="utf-8")
        for lg, ref, slug, anchor in re.findall(
            r"\]\(\.\./([a-z0-9_]+)/reference/([a-z0-9_-]+)/([a-z0-9-]+)\.md#([A-Za-z0-9_-]+)\)", body
        ):
            target = DOCS / lg / "reference" / ref / f"{slug}.md"
            ids = (
                {i for _off, i in generate._heading_ids(target.read_text(encoding="utf-8"))} if target.exists() else ()
            )
            if anchor not in ids:
                broken.append(f"{page.name} -> {lg}/reference/{ref}/{slug}.md#{anchor}")
    assert not broken, "stale tutorial links (re-run render_notebooks.py):\n" + "\n".join(sorted(set(broken))[:20])


@pytest.mark.skipif(not os.environ.get("SDV_PY_LIVE_TESTS"), reason="notebook execution hits live APIs")
def test_notebooks_are_valid_json_and_declare_a_kernel():
    for nb in NOTEBOOKS:
        doc = json.loads(nb.read_text(encoding="utf-8"))
        assert doc["metadata"]["kernelspec"]["name"]
