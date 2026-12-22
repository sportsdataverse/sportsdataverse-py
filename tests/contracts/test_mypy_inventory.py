"""Keep new mypy targets protected after merge, even if the target count stays flat."""

import json
from pathlib import Path

from tools import maintainer_inventory
from tools.quality_scoreboard import _target_regressions, handwritten_files, mypy_targets

ROOT = Path(__file__).resolve().parents[2]


def _inventory_matches(board, actual):
    # With distinct paths and equal sizes, a valid one-for-one substitution
    # is the only way to pass the scoreboard's path check without exact equality.
    protected = board["details"]["mypy_targets"]
    if len(set(actual)) != len(actual) or len(set(protected)) != len(protected) or len(actual) != len(protected):
        return False
    return not _target_regressions(board, {"details": {"mypy_targets": actual}})


def test_inventory_allows_only_an_exact_approved_move():
    board = {"details": {"mypy_targets": ["a", "b"]}}
    assert _inventory_matches(board, ["b", "a"])
    assert not _inventory_matches(board, ["a", "c"])
    board["details"]["mypy_target_replacements"] = {"b": "c"}
    assert _inventory_matches(board, ["a", "b"])  # pending
    assert _inventory_matches(board, ["a", "c"])  # applied
    assert not _inventory_matches(board, ["a", "d"])
    assert not _inventory_matches(board, ["a", "b", "c"])
    assert not _inventory_matches(board, ["a", "a"])
    assert not _inventory_matches(board, ["a"])


def _handwritten_count_matches(board, actual, count):
    floor = board["metrics"]["mypy_handwritten_files"]["value"]
    # During the approved migration the old inventory and floor remain in
    # place until the next snapshot. A pending mapping alone changes nothing.
    moved = set(board["details"]["mypy_targets"]) - set(actual)
    return count == floor or (count > floor and bool(moved) and _inventory_matches(board, actual))


def test_handwritten_floor_can_only_rise_during_an_approved_move():
    board = {
        "details": {"mypy_targets": ["a", "tool"], "mypy_target_replacements": {"tool": "library"}},
        "metrics": {"mypy_handwritten_files": {"value": 1}},
    }
    assert _handwritten_count_matches(board, ["a", "library"], 2)
    assert not _handwritten_count_matches(board, ["a", "library"], 0)
    assert not _handwritten_count_matches(board, ["a", "tool"], 2)
    assert not _handwritten_count_matches(board, ["a", "unknown"], 2)


def _mismatch_message(board, actual):
    protected = set(board["details"]["mypy_targets"])
    return (
        f"Unprotected paths {sorted(set(actual) - protected)}. "
        f"Missing protected paths {sorted(protected - set(actual))}. "
        "Restore missing targets or apply an approved replacement. For passing additions run "
        "python tools/quality_scoreboard.py --protect-mypy-additions"
    )


def test_inventory_failure_identifies_both_sides_of_a_swap():
    board = {"details": {"mypy_targets": ["old.py"]}}
    message = _mismatch_message(board, ["new.py"])
    assert "new.py" in message and "old.py" in message and "--protect-mypy-additions" in message


def test_configured_and_protected_mypy_paths_agree():
    board = json.loads((ROOT / "baseline/scoreboard-devel.json").read_text(encoding="utf-8"))
    actual = mypy_targets(ROOT)
    assert _inventory_matches(board, actual), _mismatch_message(board, actual)
    assert not [path for path in actual if not (ROOT / path).is_file()]
    assert board["metrics"]["mypy_checked_files"]["value"] == len(actual)
    assert _handwritten_count_matches(board, actual, len(set(actual).intersection(handwritten_files(ROOT))))


def test_maintainer_guide_matches_the_protected_inventory():
    guide = maintainer_inventory.GUIDE.read_text(encoding="utf-8")
    expected = maintainer_inventory.update(guide, maintainer_inventory.render(ROOT))
    assert guide == expected, "Refresh the module table with python -m tools.maintainer_inventory"
