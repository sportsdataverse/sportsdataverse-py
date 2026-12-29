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


def _require_complete_coverage(handwritten, targets):
    # A file absent from both the configured and protected inventories still has to be checked.
    missing = sorted(set(handwritten) - set(targets))
    assert not missing, (
        f"Handwritten files outside mypy: {missing}. Add them to [tool.mypy].files, run the full mypy "
        "check, then refresh the protected inventory and maintainer guide."
    )


def test_coverage_detects_unlisted_files_even_when_both_inventories_agree(tmp_path):
    import pytest

    game = "sportsdataverse/baseball/_espn_baseball_game_tables.py"
    season = "sportsdataverse/baseball/_espn_baseball_season_tables.py"
    generated = "sportsdataverse/parsed/mlb.py"
    for path in (game, season, generated):
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / path).read_bytes())
    files = handwritten_files(tmp_path)
    assert generated not in files
    # Independent additions can land in either order with only one side registered.
    for listed, missing in ((season, game), (game, season)):
        board = {"details": {"mypy_targets": [listed]}}
        assert _inventory_matches(board, [listed])
        with pytest.raises(AssertionError, match="outside mypy") as exc:
            _require_complete_coverage(files, [listed])
        assert missing in str(exc.value)
        _require_complete_coverage(files, [listed, missing])

    moved = game.replace("game_tables", "renamed_game_tables")
    (tmp_path / game).rename(tmp_path / moved)
    with pytest.raises(AssertionError, match="renamed_game_tables"):
        _require_complete_coverage(handwritten_files(tmp_path), [game, season])
    _require_complete_coverage(handwritten_files(tmp_path), [moved, season])


def test_configured_and_protected_mypy_paths_agree():
    board = json.loads((ROOT / "baseline/scoreboard-devel.json").read_text(encoding="utf-8"))
    actual = mypy_targets(ROOT)
    assert _inventory_matches(board, actual), _mismatch_message(board, actual)
    assert not [path for path in actual if not (ROOT / path).is_file()]
    assert board["metrics"]["mypy_checked_files"]["value"] == len(actual)
    handwritten = handwritten_files(ROOT)
    _require_complete_coverage(handwritten, actual)
    assert _handwritten_count_matches(board, actual, len(handwritten))


def test_maintainer_guide_matches_the_protected_inventory():
    guide = maintainer_inventory.GUIDE.read_text(encoding="utf-8")
    expected = maintainer_inventory.update(guide, maintainer_inventory.render(ROOT))
    assert guide == expected, "Refresh the module table with python -m tools.maintainer_inventory"


def test_local_inventory_check_covers_inputs_and_guide():
    import re

    import yaml

    config = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text(encoding="utf8"))
    (check,) = (h for repo in config["repos"] for h in repo["hooks"] if h["id"] == "maintainer-inventory")
    assert check["entry"].split() == ["uv", "run", "--frozen", "python", "-m", "tools.maintainer_inventory", "--check"]
    assert check["pass_filenames"] is False
    assert set(check["stages"]) == {"pre-commit", "pre-push"}
    for path in (
        "pyproject.toml",
        "baseline/scoreboard-devel.json",
        "docs/architecture/maintainability.md",
        "tools/maintainer_inventory.py",
    ):
        assert (ROOT / path).is_file() and re.fullmatch(check["files"], path)
