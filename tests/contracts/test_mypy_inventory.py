"""Keep new mypy targets protected after merge, even if the target count stays flat."""

import json
from pathlib import Path

from tools.quality_scoreboard import handwritten_files, mypy_targets

ROOT = Path(__file__).resolve().parents[2]


def test_configured_and_protected_mypy_paths_agree():
    board = json.loads((ROOT / "baseline/scoreboard-devel.json").read_text(encoding="utf-8"))
    actual = mypy_targets(ROOT)
    protected = board["details"]["mypy_targets"]
    assert len(set(actual)) == len(actual), "duplicate mypy target"
    assert sorted(actual) == sorted(protected), "update the protected mypy inventory with the configured file list"
    assert not [path for path in actual if not (ROOT / path).is_file()]
    assert board["metrics"]["mypy_checked_files"]["value"] == len(actual)
    assert board["metrics"]["mypy_handwritten_files"]["value"] == len(set(actual).intersection(handwritten_files(ROOT)))
