"""An inventory refresh may only replace its marked section."""

import pytest

from tools.maintainer_inventory import END, ROOT, START, render, update


def test_refresh_is_idempotent_and_preserves_history():
    before = f"Dated review\n{START}\nold\n{END}\nOriginal notes\n"
    current = render(ROOT)
    refreshed = update(before, current)
    assert refreshed == f"Dated review\n{current}\nOriginal notes\n"
    assert "package root" in current
    assert update(refreshed, current) == refreshed


@pytest.mark.parametrize("body", [START, END, END + START, START + END + START])
def test_ambiguous_markers_are_rejected(body):
    with pytest.raises(ValueError, match="markers"):
        update(body, "replacement")


def test_two_additions_share_one_projection_in_either_order(tmp_path, monkeypatch):
    import json
    from tools import maintainer_inventory as inventory

    guide = tmp_path / inventory.GUIDE.relative_to(ROOT)
    guide.parent.mkdir(parents=True)
    guide.write_bytes(inventory.GUIDE.read_bytes())
    board = tmp_path / "baseline/scoreboard-devel.json"
    board.parent.mkdir()
    snapshot = json.loads((ROOT / "baseline/scoreboard-devel.json").read_bytes())
    targets = inventory.mypy_targets(ROOT)
    paths = sorted(set(targets).intersection(inventory.handwritten_files(ROOT)))[:3]
    for path in paths:
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / path).read_bytes())
    snapshot["details"]["mypy_targets"] = paths[:1]
    for key in ("mypy_checked_files", "mypy_handwritten_files"):
        snapshot["metrics"][key]["value"] = 1
    board.write_text(json.dumps(snapshot), encoding="utf8")
    monkeypatch.setattr(inventory, "mypy_targets", lambda root: paths)
    monkeypatch.setattr(inventory, "handwritten_files", lambda root: paths)
    result = inventory.projection(tmp_path, check=True)
    assert "3 of 3" in result[guide][1]
    assert json.loads(result[board][1])["details"]["mypy_targets"] == sorted(paths)
    paths.reverse()
    assert inventory.projection(tmp_path, check=False) == result
    for path, (before, after) in result.items():
        assert path.read_text(encoding="utf8") == before
        path.write_text(after, encoding="utf8")
    assert all(before == after for before, after in inventory.projection(tmp_path, check=True).values())
    paths.pop()
    with pytest.raises(ValueError, match="replacement"):
        inventory.projection(tmp_path, check=False)


def test_generated_counts_match_the_full_protected_path_set(monkeypatch):
    import json
    import re
    from tools import maintainer_inventory as inventory

    configured = inventory.mypy_targets(ROOT)
    board = json.loads((ROOT / "baseline/scoreboard-devel.json").read_bytes())
    targets = set(configured)
    files = set(inventory.handwritten_files(ROOT))
    if not board["details"].get("mypy_target_replacements"):
        assert sorted(targets) == board["details"]["mypy_targets"]
    rendered = render(ROOT)
    assert f"{len(targets):,} paths" in rendered
    rows = re.findall(r"^\| `[^`]+` \| (\d+) \| (\d+) \|$", rendered, re.MULTILINE)
    assert sum(int(checked) for checked, _ in rows) == len(files & targets)
    assert sum(int(total) for _, total in rows) == len(files)
    assert set(re.findall(r"^- \[`([^`]+)`\]", rendered, re.MULTILINE)) == files - targets
    monkeypatch.setattr(inventory, "mypy_targets", lambda root: [*configured, configured[0]])
    with pytest.raises(ValueError, match="duplicate mypy target"):
        render(ROOT)


def test_installed_inventory_checks_the_exact_module_path(tmp_path):
    from tools.maintainer_inventory import check_wheel_modules

    module = "sportsdataverse/nhl/nhl_api_web_parsers.py"
    check_wheel_modules(ROOT, {module})
    with pytest.raises(RuntimeError, match=module):
        check_wheel_modules(tmp_path, {module})
