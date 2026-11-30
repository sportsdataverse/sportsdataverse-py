"""Run the ``guard`` tests: fast repo-wide static checks (pre-push, and the PR lint job).

``pytest -m guard`` alone collects the whole tree (~35k tests, minutes) just to deselect it, so the guards
live in top-level ``tests/test_*.py`` modules and this collects only those (~30 s). The marker is the one
list: tag a new top-level guard module with ``pytestmark = pytest.mark.guard``.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

if __name__ == "__main__":
    files = sorted(str(p) for p in (ROOT / "tests").glob("test_*.py"))
    sys.exit(
        pytest.main(["-m", "guard", "-q", "-p", "no:cacheprovider", "--rootdir", str(ROOT), *files, *sys.argv[1:]])
    )
