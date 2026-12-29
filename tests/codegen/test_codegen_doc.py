"""The codegen architecture page exists, covers the real pipeline, and the drift hooks see generate.py."""

from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "docs" / "docs" / "architecture" / "codegen.md"
PRECOMMIT = ROOT / ".pre-commit-config.yaml"

_REQUIRED_HEADINGS = [
    "## Inputs",
    "## API generation",
    "## Docs-site generation",
    "## How the two differ",
    "## The drift gate",
    "## Downstream",
]


def test_the_page_exists():
    assert DOC.exists()


@pytest.mark.parametrize("heading", _REQUIRED_HEADINGS)
def test_required_heading(heading):
    assert heading in DOC.read_text(encoding="utf-8")


def test_the_retired_sphinx_instructions_are_gone():
    assert not (ROOT / "docs_instructions.md").exists()


def test_the_page_names_the_five_build_stages():
    text = DOC.read_text(encoding="utf-8")
    assert "`build()`" not in text  # the staging stage was deleted with tools/codegen/_generated (A-L1)
    for stage in (
        "build_live()",
        "build_parsed_live()",
        "build_flat_live()",
        "build_loaders_live()",
        "build_docs()",
    ):
        assert stage in text


def test_the_page_names_the_four_schema_source_shapes():
    text = DOC.read_text(encoding="utf-8")
    for shape in (
        "schemas/<name>.yaml",
        "schemas/<name>/<league>.yaml",
        "schemas/native/<stem>/",
        "schemas/autodoc/<league>/",
    ):
        assert shape in text


def test_every_count_the_page_states_matches_the_code():
    """The page is a replacement for stale prose, so its own numbers are gated."""
    import json

    from tools.codegen import generate, spec

    text = DOC.read_text(encoding="utf-8")
    cfg = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
    registry = json.loads(generate.render_leagues_json())
    facts = {
        "leagues.yaml league count": f"({len(cfg.leagues)} leagues)",
        "flat API count": f"the {len(generate.FLAT_APIS)} flat-API YAMLs",
        "registry league count": f"{sum(len(s['leagues']) for s in registry['sports'])} leagues across",
        "page budget": f"{generate._PAGE_MD_BUDGET // 1000} KB of",
    }
    missing = {k: v for k, v in facts.items() if v not in text}
    assert not missing, f"the page states a stale number: {missing}"


def _hook(hook_id: str) -> dict:
    doc = yaml.safe_load(PRECOMMIT.read_text(encoding="utf-8"))
    for repo in doc["repos"]:
        for hook in repo.get("hooks") or []:
            if hook.get("id") == hook_id:
                return hook
    raise AssertionError(f"no hook {hook_id}")


@pytest.mark.parametrize("hook_id", ["sdv-codegen", "codegen-drift-prepush"])
@pytest.mark.parametrize("path", ["tools/codegen/generate.py", "tools/codegen/sources.py", "CHANGELOG.md"])
def test_the_drift_hooks_match_generate_py_and_the_changelog(hook_id, path):
    assert re.search(_hook(hook_id)["files"], path), f"{hook_id} does not fire on {path}"


@pytest.mark.parametrize("hook_id", ["sdv-codegen", "codegen-drift-prepush"])
def test_the_drift_hooks_still_match_their_original_inputs(hook_id):
    pattern = _hook(hook_id)["files"]
    for path in (
        "tools/codegen/endpoints/leagues.yaml",
        "tools/codegen/schemas/autodoc/nfl/x.yaml",
        "tools/codegen/templates/league_index.md.jinja",
    ):
        assert re.search(pattern, path)


def test_prepush_checks_regeneration_and_every_pr_docs_gate():
    """A current render can still lack a return schema when a shared annotation changes."""
    workflow = yaml.safe_load((ROOT / ".github/workflows/codegen.yml").read_text(encoding="utf-8"))
    steps = workflow["jobs"]["drift-check"]["steps"]
    coverage = next(step for step in steps if step.get("name", "").startswith("Docs coverage"))
    selectors = {arg for arg in shlex.split(coverage["run"]) if arg.startswith("tests/")}
    assert (
        "tests/codegen/test_autodoc_schema_coverage.py::test_every_dataframe_autodoc_function_has_a_schema" in selectors
    )
    hook = _hook("codegen-drift-prepush")
    assert selectors | {"tests/codegen/test_check.py::test_codegen_drift_clean"} <= set(shlex.split(hook["entry"]))
    for path in ("sportsdataverse/hockeytech/_parsers.py", "tools/codegen/autodoc_example_args.yaml"):
        assert re.search(hook["files"], path)


def test_the_prepush_hook_still_matches_the_docs_tree():
    assert re.search(_hook("codegen-drift-prepush")["files"], "docs/docs/nfl/index.md")


@pytest.mark.parametrize("hook_id", ["sdv-codegen", "codegen-drift-prepush"])
@pytest.mark.parametrize(
    "path",
    [
        "tools/codegen/manual_column_descriptions.yaml",
        "tools/codegen/sources.yaml",
        "tools/codegen/coverage_allowlist.yaml",
        "tools/codegen/r_exports.yaml",
        "tools/codegen/r_column_descriptions.yaml",
        "tools/codegen/espn_rename_map.yaml",
        "tools/hooks/sync_docs_changelog.py",
    ],
)
def test_the_drift_hooks_match_every_top_level_codegen_input(hook_id, path):
    """A-31: the top-level codegen YAMLs and the changelog renderer feed ``--check`` too."""
    assert re.search(_hook(hook_id)["files"], path), f"{hook_id} does not fire on {path}"


def test_the_prepush_hook_matches_a_public_docstring():
    """A-31: the reference pages render package docstrings and ``__all__``, so a package edit is a codegen input."""
    assert re.search(_hook("codegen-drift-prepush")["files"], "sportsdataverse/nfl/nfl_loaders.py")


def test_the_prepush_hook_matches_a_changelog_fragment():
    """The leak gate scans ``changelog.d/*.md``, so a fragment is a ``--check`` input at pre-push."""
    assert re.search(_hook("codegen-drift-prepush")["files"], "changelog.d/x.fixed.md")


@pytest.mark.parametrize("hook_id", ["sdv-codegen", "codegen-drift-prepush"])
def test_the_drift_hooks_skip_unrelated_files(hook_id):
    for path in ("tools/codegen/notes/x.md", "tools/hooks/check_commit_msg.py", "tests/codegen/test_x.py"):
        assert not re.search(_hook(hook_id)["files"], path), f"{hook_id} fires on {path}"


def test_incremental_check_runs_before_the_required_full_check():
    preview = _hook("changed-league-docs")
    assert "--before-full" in preview["entry"]
    assert set(preview["stages"]) == {"pre-commit", "pre-push"}
    assert re.search(preview["files"], "sportsdataverse/nba/nba_play_context.py")
    config = PRECOMMIT.read_text(encoding="utf8")
    assert config.index("id: changed-league-docs") < config.index("id: codegen-drift-prepush")
    assert "test_codegen_drift_clean" in _hook("codegen-drift-prepush")["entry"]
