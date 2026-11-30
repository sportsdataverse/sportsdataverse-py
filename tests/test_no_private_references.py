"""No tracked file names the maintainers' private reference material.

The check lives in ``tools/hooks/check_private_refs.py`` so pre-commit can run it on the staged files; this
test runs it over every tracked file (``guard``: it also runs on every PR and at pre-push).
"""

from __future__ import annotations

import importlib.util
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

_spec = importlib.util.spec_from_file_location("check_private_refs", ROOT / "tools" / "hooks" / "check_private_refs.py")
check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(check)

pytestmark = pytest.mark.guard


def _tracked() -> list[str]:
    if shutil.which("git") is None or not (ROOT / ".git").exists():
        pytest.skip("not a git checkout")
    out = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout
    return [p for p in out.decode("utf-8").split("\0") if p]


def test_no_tracked_file_names_private_reference_material() -> None:
    hits = check.scan(_tracked())
    assert hits == [], "state the fact or a public source instead:\n" + "\n".join(hits)


def test_the_hook_flags_a_planted_reference_and_passes_a_clean_file(tmp_path) -> None:
    (tmp_path / "bad.md").write_text("see the " + "Claude" + "Cowork notes\n", encoding="utf-8")
    (tmp_path / "ok.md").write_text("see the public docs\n", encoding="utf-8")
    assert check.scan(["bad.md"], tmp_path) == ["bad.md:1: " + "Claude" + "Cowork"]
    assert check.scan(["ok.md", "missing.md"], tmp_path) == []
