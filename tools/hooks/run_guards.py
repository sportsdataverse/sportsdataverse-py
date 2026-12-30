"""Run the ``guard`` tests: fast repo-wide static checks (pre-push, and the PR lint job).

``pytest -m guard`` alone collects the whole tree (~35k tests, minutes) just to deselect it, so the guards
live in top-level ``tests/test_*.py`` modules and this collects only those (~30 s). The marker is the one
list: tag a new top-level guard module with ``pytestmark = pytest.mark.guard``.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def guard_inputs(tests: Path) -> list[str]:
    """Fail before collection if a guard would be silently excluded from the fast suite."""
    files = sorted(tests.glob("test_*.py"))
    for path in tests.rglob("*.py"):
        if path.parent == tests and path.name.startswith("test_"):
            continue
        if not (path.name.startswith("test_") or path.name.endswith("_test.py")):
            continue
        source = path.read_bytes()
        if b"guard" not in source:
            continue
        for node in ast.walk(ast.parse(source, filename=str(path))):
            if (
                isinstance(node, ast.Attribute)
                and node.attr == "guard"
                and isinstance(node.value, ast.Attribute)
                and node.value.attr == "mark"
            ):
                raise SystemExit(f"{path}:{node.lineno}: move guard to a top-level tests/test_*.py module")
    return [str(path) for path in files]


if __name__ == "__main__":
    files = guard_inputs(ROOT / "tests")
    sys.exit(
        pytest.main(["-m", "guard", "-q", "-p", "no:cacheprovider", "--rootdir", str(ROOT), *files, *sys.argv[1:]])
    )
